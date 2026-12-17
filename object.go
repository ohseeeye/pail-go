package pail

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strconv"
	"strings"
)

// Stat returns metadata for key without downloading its content (HeadObject).
func (b *Bucket) Stat(ctx context.Context, key string) (ObjectInfo, error) {
	if err := b.validateKey(key); err != nil {
		return ObjectInfo{}, err
	}
	resp, err := b.client.do(ctx, requestSpec{
		method:       http.MethodHead,
		bucket:       b.name,
		key:          key,
		expectStatus: []int{http.StatusOK},
	})
	if err != nil {
		return ObjectInfo{}, err
	}
	defer resp.Body.Close()
	return parseObjectInfo(key, resp.Header), nil
}

// Get opens key for reading (GetObject). The HTTP response is checked before
// returning, so missing objects fail immediately with [ErrNotFound].
func (b *Bucket) Get(ctx context.Context, key string, opts *GetOptions) (ObjectReader, error) {
	if err := b.validateKey(key); err != nil {
		return nil, err
	}
	headers := getOptionHeaders(opts)
	//nolint:bodyclose // ownership of resp.Body transfers to the returned ObjectReader.
	resp, err := b.client.do(ctx, requestSpec{
		method:       http.MethodGet,
		bucket:       b.name,
		key:          key,
		headers:      headers,
		expectStatus: []int{http.StatusOK},
	})
	if err != nil {
		return nil, err
	}
	return &objectReader{
		ReadCloser: resp.Body,
		info:       parseObjectInfo(key, resp.Header),
	}, nil
}

// GetRange opens the half-open byte range [offset0, offset1) of key.
// If offset1 is negative, all bytes from offset0 to EOF are returned.
//
// The returned [ObjectReader.Info] reports the full object's metadata (using
// Content-Range's total size when provided by the server). If the server
// ignores the Range header and returns 200 OK, GetRange skips the prefix and
// limits the returned stream locally without buffering the object.
func (b *Bucket) GetRange(ctx context.Context, key string, offset0, offset1 int64, opts *GetOptions) (ObjectReader, error) {
	if err := b.validateKey(key); err != nil {
		return nil, err
	}
	if offset0 < 0 || (offset1 >= 0 && offset1 < offset0) {
		return nil, fmt.Errorf("s3: invalid range [%d, %d): %w", offset0, offset1, ErrInvalidRange)
	}
	if offset0 == 0 && offset1 < 0 {
		return b.Get(ctx, key, opts)
	}

	headers := getOptionHeaders(opts)
	// HTTP Range cannot express an empty range; issue a HEAD to validate
	// existence, conditions, and range bounds without transferring the body.
	if offset1 == offset0 {
		resp, err := b.client.do(ctx, requestSpec{
			method:       http.MethodHead,
			bucket:       b.name,
			key:          key,
			headers:      headers,
			expectStatus: []int{http.StatusOK},
		})
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		info := parseObjectInfo(key, resp.Header)
		if offset0 > info.Size {
			return nil, fmt.Errorf("s3: range start %d exceeds object size %d: %w", offset0, info.Size, ErrInvalidRange)
		}
		return &objectReader{ReadCloser: http.NoBody, info: info}, nil
	}

	if offset1 < 0 {
		headers.Set("Range", fmt.Sprintf("bytes=%d-", offset0))
	} else {
		headers.Set("Range", fmt.Sprintf("bytes=%d-%d", offset0, offset1-1))
	}

	resp, err := b.client.do(ctx, requestSpec{
		method:       http.MethodGet,
		bucket:       b.name,
		key:          key,
		headers:      headers,
		expectStatus: []int{http.StatusPartialContent, http.StatusOK},
	})
	if err != nil {
		return nil, err
	}

	info := parseObjectInfo(key, resp.Header)
	if resp.StatusCode == http.StatusPartialContent {
		return &objectReader{ReadCloser: resp.Body, info: info}, nil
	}

	// Server ignored Range and sent the full object (200 OK).
	if resp.ContentLength >= 0 {
		end := info.Size
		if offset1 >= 0 && offset1 < end {
			end = offset1
		}
		if offset0 > end {
			_ = resp.Body.Close()
			return nil, fmt.Errorf("s3: range start %d exceeds object size %d: %w", offset0, info.Size, ErrInvalidRange)
		}
		if offset0 > 0 {
			if _, err := io.CopyN(io.Discard, resp.Body, offset0); err != nil {
				_ = resp.Body.Close()
				if err == io.EOF {
					err = io.ErrUnexpectedEOF
				}
				return nil, fmt.Errorf("s3: skip range prefix: %w", err)
			}
		}
		return &objectReader{
			ReadCloser: &limitedReadCloser{
				LimitedReader: io.LimitedReader{R: resp.Body, N: end - offset0},
				Closer:        resp.Body,
			},
			info: info,
		}, nil
	}

	// Unknown-length 200 OK fallback: skip prefix and optionally cap length.
	if offset0 > 0 {
		if _, err := io.CopyN(io.Discard, resp.Body, offset0); err != nil {
			_ = resp.Body.Close()
			if err == io.EOF {
				return nil, fmt.Errorf("s3: range start %d exceeds stream length: %w", offset0, ErrInvalidRange)
			}
			return nil, fmt.Errorf("s3: skip range prefix: %w", err)
		}
	}
	if offset1 >= 0 {
		return &objectReader{
			ReadCloser: &limitedReadCloser{
				LimitedReader: io.LimitedReader{R: resp.Body, N: offset1 - offset0},
				Closer:        resp.Body,
			},
			info: info,
		}, nil
	}
	return &objectReader{ReadCloser: resp.Body, info: info}, nil
}

// PutBytes uploads a byte slice directly to key via PutObject.
func (b *Bucket) PutBytes(ctx context.Context, key string, data []byte, opts *PutOptions) (ObjectInfo, error) {
	if err := b.validateKey(key); err != nil {
		return ObjectInfo{}, err
	}
	headers := putOptionHeaders(opts)
	var payloadHash string
	if b.client.payloadSigning != PayloadUnsigned {
		payloadHash = sha256Hex(data)
	}
	var body io.Reader
	if len(data) > 0 {
		body = bytes.NewReader(data)
	}

	resp, err := b.client.do(ctx, requestSpec{
		method:        http.MethodPut,
		bucket:        b.name,
		key:           key,
		headers:       headers,
		body:          body,
		contentLength: int64(len(data)),
		payloadHash:   payloadHash,
		expectStatus:  []int{http.StatusOK, http.StatusCreated},
	})
	if err != nil {
		return ObjectInfo{}, err
	}
	defer func() {
		drainBody(resp.Body)
		_ = resp.Body.Close()
	}()

	return putResultInfo(key, int64(len(data)), opts, resp.Header), nil
}

// Put uploads the contents of r to key. Small known-size uploads use PutObject
// directly; larger or unknown-size readers stream automatically via [Bucket.OpenWriter].
func (b *Bucket) Put(ctx context.Context, key string, r io.Reader, opts *PutOptions) (ObjectInfo, error) {
	if err := b.validateKey(key); err != nil {
		return ObjectInfo{}, err
	}
	if r == nil {
		return b.PutBytes(ctx, key, nil, opts)
	}

	contentLen := int64(-1)
	if opts != nil && opts.Size > 0 {
		contentLen = opts.Size
	} else if n, ok := readerLen(r); ok {
		contentLen = n
	}

	partSize := b.resolvePartSize(0)
	if opts != nil && opts.PartSize > 0 {
		partSize = b.resolvePartSize(opts.PartSize)
	}

	// Stream unknown-size or large readers through ObjectWriter so every PUT /
	// UploadPart carries an exact Content-Length (required by S3/GCS) and large
	// streams use multipart upload automatically.
	if contentLen < 0 || contentLen > int64(partSize) {
		var wopts WriterOptions
		wopts.PartSize = partSize
		wopts.ForceMultipart = contentLen > int64(partSize)
		if opts != nil {
			wopts.ContentType = opts.ContentType
			wopts.Metadata = opts.Metadata
			wopts.IfMatch = opts.IfMatch
			wopts.IfNoneMatch = opts.IfNoneMatch
			wopts.Concurrency = opts.Concurrency
		}
		w, err := b.OpenWriter(ctx, key, &wopts)
		if err != nil {
			return ObjectInfo{}, err
		}
		defer func() { _ = w.Cancel() }()

		if _, err := io.Copy(w, r); err != nil {
			return ObjectInfo{}, err
		}
		return w.Commit()
	}

	headers := putOptionHeaders(opts)
	resp, err := b.client.do(ctx, requestSpec{
		method:        http.MethodPut,
		bucket:        b.name,
		key:           key,
		headers:       headers,
		body:          r,
		contentLength: contentLen,
		expectStatus:  []int{http.StatusOK, http.StatusCreated},
	})
	if err != nil {
		return ObjectInfo{}, err
	}
	defer func() {
		drainBody(resp.Body)
		_ = resp.Body.Close()
	}()

	return putResultInfo(key, contentLen, opts, resp.Header), nil
}

// Delete removes key from the bucket. Deleting a non-existent key succeeds.
func (b *Bucket) Delete(ctx context.Context, key string) error {
	if err := b.validateKey(key); err != nil {
		return err
	}
	resp, err := b.client.do(ctx, requestSpec{
		method:       http.MethodDelete,
		bucket:       b.name,
		key:          key,
		expectStatus: []int{http.StatusNoContent, http.StatusOK, http.StatusNotFound},
	})
	if err != nil {
		return err
	}
	drainBody(resp.Body)
	return resp.Body.Close()
}

func (b *Bucket) validateKey(key string) error {
	if b.name == "" {
		return errors.New("s3: bucket name is required")
	}
	if key == "" {
		return errors.New("s3: object key is required")
	}
	return nil
}

func getOptionHeaders(opts *GetOptions) http.Header {
	h := make(http.Header)
	if opts == nil {
		return h
	}
	if opts.IfMatch != "" {
		h.Set("If-Match", opts.IfMatch)
	}
	if opts.IfNoneMatch != "" {
		h.Set("If-None-Match", opts.IfNoneMatch)
	}
	return h
}

func putOptionHeaders(opts *PutOptions) http.Header {
	h := make(http.Header)
	if opts == nil {
		return h
	}
	if opts.ContentType != "" {
		h.Set("Content-Type", opts.ContentType)
	}
	if opts.IfMatch != "" {
		h.Set("If-Match", opts.IfMatch)
	}
	if opts.IfNoneMatch != "" {
		h.Set("If-None-Match", opts.IfNoneMatch)
	}
	for k, v := range opts.Metadata {
		h.Set("X-Amz-Meta-"+strings.ToLower(k), v)
	}
	return h
}

func putResultInfo(key string, size int64, opts *PutOptions, h http.Header) ObjectInfo {
	info := ObjectInfo{
		Key:  key,
		Size: size,
		ETag: h.Get("ETag"),
	}
	if opts != nil {
		info.ContentType = opts.ContentType
		if len(opts.Metadata) > 0 {
			info.Metadata = make(map[string]string, len(opts.Metadata))
			for k, v := range opts.Metadata {
				info.Metadata[strings.ToLower(k)] = v
			}
		}
	}
	return info
}

func parseObjectInfo(key string, h http.Header) ObjectInfo {
	info := ObjectInfo{
		Key:         key,
		ETag:        h.Get("ETag"),
		ContentType: h.Get("Content-Type"),
	}
	if total, ok := parseContentRangeTotal(h.Get("Content-Range")); ok {
		info.Size = total
	} else if cl := h.Get("Content-Length"); cl != "" {
		if n, err := strconv.ParseInt(cl, 10, 64); err == nil {
			info.Size = n
		}
	}
	if lm := h.Get("Last-Modified"); lm != "" {
		if t, err := http.ParseTime(lm); err == nil {
			info.LastModified = t
		}
	}
	for name, vals := range h {
		lower := strings.ToLower(name)
		if metaKey, ok := strings.CutPrefix(lower, "x-amz-meta-"); ok && len(vals) > 0 {
			if info.Metadata == nil {
				info.Metadata = make(map[string]string)
			}
			info.Metadata[metaKey] = strings.Join(vals, ",")
		}
	}
	if info.Metadata != nil {
		info.Metadata = maps.Clone(info.Metadata)
	}
	return info
}

// parseContentRangeTotal parses the total entity size from an HTTP Content-Range
// header such as "bytes 0-9/100".
func parseContentRangeTotal(v string) (int64, bool) {
	if v == "" {
		return 0, false
	}
	_, totalStr, ok := strings.Cut(v, "/")
	if !ok || totalStr == "*" {
		return 0, false
	}
	n, err := strconv.ParseInt(strings.TrimSpace(totalStr), 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

func readerLen(r io.Reader) (int64, bool) {
	switch v := r.(type) {
	case *bytes.Reader:
		return int64(v.Len()), true
	case *bytes.Buffer:
		return int64(v.Len()), true
	case *strings.Reader:
		return int64(v.Len()), true
	default:
		return 0, false
	}
}
