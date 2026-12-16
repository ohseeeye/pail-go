package pail

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	// MinPartSize is the minimum non-final multipart part size permitted by S3 (5 MiB).
	MinPartSize = 5 << 20

	// DefaultPartSize is the default part size buffered by [ObjectWriter] (8 MiB).
	DefaultPartSize = 8 << 20

	// MaxSingleCopySize is the maximum object size for a single CopyObject call (5 GiB).
	MaxSingleCopySize = 5 << 30

	maxMultipartParts   = 10000
	defaultAbortTimeout = 30 * time.Second
)

// ObjectWriter provides a streaming, resumable handle for uploading an object,
// modeled after ohseeeye/oci's BlobWriter.
//
// Small uploads that fit within a single part take a one-request PutObject fast
// path on [ObjectWriter.Commit] unless [ObjectWriter.ID] was requested or
// [WriterOptions.ForceMultipart] was set. Larger uploads transition smoothly to
// S3 multipart upload.
type ObjectWriter interface {
	// Write appends bytes to the object upload.
	io.Writer

	// Close flushes complete parts and releases local resources WITHOUT aborting
	// a started multipart upload, allowing it to be resumed later via
	// [Bucket.ResumeWriter] and [ObjectWriter.ID].
	io.Closer

	// Size returns the total number of bytes accepted by this writer so far
	// (including previously uploaded parts when resumed).
	Size() int64

	// ChunkSize returns the fixed multipart part size in bytes (>= MinPartSize).
	ChunkSize() int

	// ID returns the S3 UploadID for resuming this upload. Calling ID on a new
	// writer initiates the multipart upload if it has not started yet.
	ID() string

	// Commit finalizes the upload and makes the object visible at its key.
	Commit() (ObjectInfo, error)

	// Cancel aborts the upload and reclaims any uploaded parts. Cancel is
	// idempotent and becomes a no-op after a successful Commit, making it safe
	// to invoke unconditionally in a defer statement.
	Cancel() error
}

func (b *Bucket) effectiveMinPartSize() int {
	if b.minPartSize > 0 {
		return b.minPartSize
	}
	return MinPartSize
}

func (b *Bucket) resolvePartSize(requested int) int {
	minPart := b.effectiveMinPartSize()
	if requested <= 0 {
		if DefaultPartSize < minPart {
			return minPart
		}
		return DefaultPartSize
	}
	if requested < minPart {
		return minPart
	}
	return requested
}

// OpenWriter starts a new streaming object upload to key.
// Small writes take a single-PutObject fast path on Commit; larger writes
// transition automatically to S3 multipart upload.
func (b *Bucket) OpenWriter(ctx context.Context, key string, opts *WriterOptions) (ObjectWriter, error) {
	if err := b.validateKey(key); err != nil {
		return nil, err
	}

	var o WriterOptions
	if opts != nil {
		o = *opts
	}
	partSize := b.resolvePartSize(o.PartSize)
	concurrency := max(o.Concurrency, 1)

	uploadCtx, cancelUpload := context.WithCancel(ctx)
	w := &objectWriter{
		bucket:       b,
		ctx:          ctx,
		uploadCtx:    uploadCtx,
		cancelUpload: cancelUpload,
		key:          key,
		opts:         o,
		partSize:     partSize,
		minPartSize:  b.effectiveMinPartSize(),
		concurrency:  concurrency,
		nextPart:     1,
		parts:        make(map[int]PartInfo),
	}
	if concurrency > 1 {
		w.sem = make(chan struct{}, concurrency)
	}

	if o.ForceMultipart {
		id, err := b.createMultipartUpload(ctx, key, o.ContentType, o.Metadata)
		if err != nil {
			cancelUpload()
			return nil, err
		}
		w.uploadID = id
	}
	return w, nil
}

// ResumeWriter resumes a previously started multipart upload using the
// uploadID returned by [ObjectWriter.ID].
func (b *Bucket) ResumeWriter(ctx context.Context, key, uploadID string, opts *WriterOptions) (ObjectWriter, error) {
	if err := b.validateKey(key); err != nil {
		return nil, err
	}
	if uploadID == "" {
		return nil, errors.New("s3: upload ID is required")
	}

	existingParts, err := b.ListParts(ctx, key, uploadID)
	if err != nil {
		return nil, err
	}

	var o WriterOptions
	if opts != nil {
		o = *opts
	}
	partSize := b.resolvePartSize(o.PartSize)
	concurrency := max(o.Concurrency, 1)

	partsMap := make(map[int]PartInfo, len(existingParts))
	var totalSize int64
	maxPart := 0
	for _, p := range existingParts {
		partsMap[p.PartNumber] = p
		totalSize += p.Size
		if p.PartNumber > maxPart {
			maxPart = p.PartNumber
		}
	}

	uploadCtx, cancelUpload := context.WithCancel(ctx)
	w := &objectWriter{
		bucket:       b,
		ctx:          ctx,
		uploadCtx:    uploadCtx,
		cancelUpload: cancelUpload,
		key:          key,
		opts:         o,
		partSize:     partSize,
		minPartSize:  b.effectiveMinPartSize(),
		concurrency:  concurrency,
		uploadID:     uploadID,
		nextPart:     maxPart + 1,
		size:         totalSize,
		parts:        partsMap,
	}
	if concurrency > 1 {
		w.sem = make(chan struct{}, concurrency)
	}
	return w, nil
}

type objectWriter struct {
	bucket       *Bucket
	ctx          context.Context
	uploadCtx    context.Context
	cancelUpload context.CancelFunc
	key          string
	opts         WriterOptions
	partSize     int
	minPartSize  int
	concurrency  int

	uploadID string
	nextPart int
	size     int64
	buf      []byte

	closed    bool
	committed bool
	canceled  bool

	sem      chan struct{}
	wg       sync.WaitGroup
	mu       sync.Mutex
	parts    map[int]PartInfo
	firstErr error
}

func (w *objectWriter) Size() int64 {
	return w.size
}

func (w *objectWriter) ChunkSize() int {
	return w.partSize
}

func (w *objectWriter) ID() string {
	if w.uploadID != "" || w.committed || w.canceled {
		return w.uploadID
	}
	if err := w.ensureMultipart(); err != nil {
		w.recordError(err)
		return ""
	}
	return w.uploadID
}

func (w *objectWriter) Write(p []byte) (int, error) {
	if w.committed || w.canceled || w.closed {
		return 0, errors.New("s3: write to closed ObjectWriter")
	}
	if err := w.getError(); err != nil {
		return 0, err
	}
	if len(p) == 0 {
		return 0, nil
	}

	written := 0
	for len(p) > 0 {
		// Only flush a full buffer once additional bytes arrive, so an upload
		// whose exact length <= partSize stays on the single-PutObject fast path.
		if len(w.buf) == w.partSize {
			if err := w.flushBuffer(); err != nil {
				return written, err
			}
		}

		if w.buf == nil {
			w.buf = make([]byte, 0, w.partSize)
		}
		space := w.partSize - len(w.buf)
		n := min(space, len(p))
		w.buf = append(w.buf, p[:n]...)
		p = p[n:]
		written += n
		w.size += int64(n)
	}
	return written, nil
}

func (w *objectWriter) Close() error {
	if w.committed || w.canceled || w.closed {
		return nil
	}
	w.closed = true
	defer w.cancelUpload()

	if err := w.getError(); err != nil {
		w.wg.Wait()
		return err
	}

	if len(w.buf) > 0 {
		if len(w.buf) < w.minPartSize {
			w.wg.Wait()
			return fmt.Errorf("s3: cannot pause multipart upload with %d buffered bytes (< %d minimum): %w",
				len(w.buf), w.minPartSize, ErrPartTooSmall)
		}
		if err := w.flushBuffer(); err != nil {
			w.wg.Wait()
			return err
		}
	}

	w.wg.Wait()
	return w.getError()
}

func (w *objectWriter) Commit() (ObjectInfo, error) {
	if w.committed {
		return ObjectInfo{}, errors.New("s3: ObjectWriter already committed")
	}
	if w.canceled {
		return ObjectInfo{}, errors.New("s3: ObjectWriter already canceled")
	}
	if w.closed {
		return ObjectInfo{}, errors.New("s3: ObjectWriter already closed")
	}
	if err := w.getError(); err != nil {
		return ObjectInfo{}, err
	}

	// Single-PutObject fast path when multipart upload was never initiated.
	if w.uploadID == "" {
		info, err := w.bucket.PutBytes(w.ctx, w.key, w.buf, &PutOptions{
			ContentType: w.opts.ContentType,
			Metadata:    w.opts.Metadata,
			IfMatch:     w.opts.IfMatch,
			IfNoneMatch: w.opts.IfNoneMatch,
		})
		if err != nil {
			return ObjectInfo{}, err
		}
		w.committed = true
		w.buf = nil
		w.cancelUpload()
		return info, nil
	}

	// Multipart path: flush any remaining tail bytes (or an empty final part
	// if ForceMultipart / ID() was used with zero written bytes).
	if len(w.buf) > 0 || (w.nextPart == 1 && len(w.parts) == 0) {
		if err := w.flushBuffer(); err != nil {
			w.wg.Wait()
			return ObjectInfo{}, err
		}
	}

	w.wg.Wait()
	if err := w.getError(); err != nil {
		return ObjectInfo{}, err
	}

	w.mu.Lock()
	completed := make([]completedPart, 0, len(w.parts))
	for _, p := range w.parts {
		completed = append(completed, completedPart{
			PartNumber: p.PartNumber,
			ETag:       p.ETag,
		})
	}
	w.mu.Unlock()

	sort.Slice(completed, func(i, j int) bool {
		return completed[i].PartNumber < completed[j].PartNumber
	})

	info, err := w.bucket.completeMultipartUpload(w.ctx, w.key, w.uploadID, completed, w.opts.IfMatch, w.opts.IfNoneMatch)
	if err != nil {
		return ObjectInfo{}, err
	}
	info.Size = w.size
	info.ContentType = w.opts.ContentType
	if len(w.opts.Metadata) > 0 {
		info.Metadata = make(map[string]string, len(w.opts.Metadata))
		for k, v := range w.opts.Metadata {
			info.Metadata[strings.ToLower(k)] = v
		}
	}
	w.committed = true
	w.cancelUpload()
	return info, nil
}

func (w *objectWriter) Cancel() error {
	if w.committed || w.canceled {
		return nil
	}
	w.canceled = true
	w.buf = nil
	w.cancelUpload()
	w.wg.Wait()

	if w.uploadID == "" {
		return nil
	}
	abortCtx, cancel := context.WithTimeout(context.WithoutCancel(w.ctx), defaultAbortTimeout)
	defer cancel()
	err := w.bucket.AbortUpload(abortCtx, w.key, w.uploadID)
	if errors.Is(err, ErrUploadNotFound) {
		return nil
	}
	return err
}

func (w *objectWriter) ensureMultipart() error {
	if w.uploadID != "" {
		return nil
	}
	id, err := w.bucket.createMultipartUpload(w.ctx, w.key, w.opts.ContentType, w.opts.Metadata)
	if err != nil {
		return err
	}
	w.uploadID = id
	return nil
}

func (w *objectWriter) flushBuffer() error {
	if err := w.ensureMultipart(); err != nil {
		return err
	}
	if w.nextPart > maxMultipartParts {
		return fmt.Errorf("s3: multipart upload exceeded maximum of %d parts", maxMultipartParts)
	}
	partNum := w.nextPart
	w.nextPart++
	chunk := w.buf
	w.buf = nil

	if w.concurrency <= 1 {
		p, err := w.bucket.uploadPart(w.uploadCtx, w.key, w.uploadID, partNum, chunk)
		if err != nil {
			w.recordError(err)
			return err
		}
		w.mu.Lock()
		w.parts[partNum] = p
		w.mu.Unlock()
		return nil
	}

	select {
	case w.sem <- struct{}{}:
	case <-w.uploadCtx.Done():
		if err := w.getError(); err != nil {
			return err
		}
		return w.uploadCtx.Err()
	}

	if err := w.getError(); err != nil {
		<-w.sem
		return err
	}

	w.wg.Add(1)
	go func(num int, data []byte) {
		defer w.wg.Done()
		defer func() { <-w.sem }()
		p, err := w.bucket.uploadPart(w.uploadCtx, w.key, w.uploadID, num, data)
		if err != nil {
			w.recordError(err)
			return
		}
		w.mu.Lock()
		w.parts[num] = p
		w.mu.Unlock()
	}(partNum, chunk)
	return nil
}

func (w *objectWriter) recordError(err error) {
	if err == nil {
		return
	}
	w.mu.Lock()
	if w.firstErr == nil {
		w.firstErr = err
		w.cancelUpload()
	}
	w.mu.Unlock()
}

func (w *objectWriter) getError() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.firstErr
}
