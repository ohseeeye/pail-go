package pail

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
)

type initiateMultipartUploadResult struct {
	UploadID string `xml:"UploadId"`
}

type completeMultipartUploadRequest struct {
	XMLName xml.Name        `xml:"http://s3.amazonaws.com/doc/2006-03-01/ CompleteMultipartUpload"`
	Parts   []completedPart `xml:"Part"`
}

type completedPart struct {
	PartNumber int    `xml:"PartNumber"`
	ETag       string `xml:"ETag"`
}

type completeMultipartUploadResult struct {
	ETag string `xml:"ETag"`
}

type copyPartResult struct {
	ETag         string `xml:"ETag"`
	LastModified string `xml:"LastModified"`
}

type listPartsResult struct {
	IsTruncated          bool   `xml:"IsTruncated"`
	NextPartNumberMarker string `xml:"NextPartNumberMarker"`
	Parts                []struct {
		PartNumber   int    `xml:"PartNumber"`
		Size         int64  `xml:"Size"`
		ETag         string `xml:"ETag"`
		LastModified string `xml:"LastModified"`
	} `xml:"Part"`
}

type listMultipartUploadsResult struct {
	IsTruncated        bool   `xml:"IsTruncated"`
	EncodingType       string `xml:"EncodingType"`
	NextKeyMarker      string `xml:"NextKeyMarker"`
	NextUploadIDMarker string `xml:"NextUploadIdMarker"`
	Uploads            []struct {
		Key       string `xml:"Key"`
		UploadID  string `xml:"UploadId"`
		Initiated string `xml:"Initiated"`
	} `xml:"Upload"`
}

func (b *Bucket) createMultipartUpload(ctx context.Context, key, contentType string, metadata map[string]string) (string, error) {
	headers := make(http.Header)
	if contentType != "" {
		headers.Set("Content-Type", contentType)
	}
	for k, v := range metadata {
		headers.Set("X-Amz-Meta-"+strings.ToLower(k), v)
	}

	resp, err := b.client.do(ctx, requestSpec{
		method:       http.MethodPost,
		bucket:       b.name,
		key:          key,
		query:        url.Values{"uploads": {""}},
		headers:      headers,
		expectStatus: []int{http.StatusOK},
	})
	if err != nil {
		return "", err
	}
	defer func() {
		drainBody(resp.Body)
		_ = resp.Body.Close()
	}()

	var out initiateMultipartUploadResult
	if err := xml.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", fmt.Errorf("s3: decode CreateMultipartUpload response: %w", err)
	}
	if out.UploadID == "" {
		return "", errors.New("s3: CreateMultipartUpload returned empty UploadId")
	}
	return out.UploadID, nil
}

func (b *Bucket) uploadPart(ctx context.Context, key, uploadID string, partNumber int, data []byte) (PartInfo, error) {
	var payloadHash string
	if b.client.payloadSigning != PayloadUnsigned {
		payloadHash = sha256Hex(data)
	}
	var body io.Reader
	if len(data) > 0 {
		body = bytes.NewReader(data)
	}

	resp, err := b.client.do(ctx, requestSpec{
		method: http.MethodPut,
		bucket: b.name,
		key:    key,
		query: url.Values{
			"partNumber": {strconv.Itoa(partNumber)},
			"uploadId":   {uploadID},
		},
		body:          body,
		contentLength: int64(len(data)),
		payloadHash:   payloadHash,
		expectStatus:  []int{http.StatusOK},
	})
	if err != nil {
		return PartInfo{}, err
	}
	defer func() {
		drainBody(resp.Body)
		_ = resp.Body.Close()
	}()

	etag := resp.Header.Get("ETag")
	if etag == "" {
		return PartInfo{}, fmt.Errorf("s3: UploadPart %d returned empty ETag", partNumber)
	}
	return PartInfo{
		PartNumber: partNumber,
		Size:       int64(len(data)),
		ETag:       etag,
	}, nil
}

func (b *Bucket) uploadPartCopy(ctx context.Context, srcBucket, srcKey, dstKey, uploadID string, partNumber int, startByte, endByte int64, sourceIfMatch string) (PartInfo, error) {
	headers := make(http.Header)
	headers.Set("X-Amz-Copy-Source", copySourceHeader(srcBucket, srcKey))
	if startByte >= 0 && endByte >= startByte {
		headers.Set("X-Amz-Copy-Source-Range", fmt.Sprintf("bytes=%d-%d", startByte, endByte))
	}
	if sourceIfMatch != "" {
		headers.Set("X-Amz-Copy-Source-If-Match", sourceIfMatch)
	}

	resp, err := b.client.do(ctx, requestSpec{
		method: http.MethodPut,
		bucket: b.name,
		key:    dstKey,
		query: url.Values{
			"partNumber": {strconv.Itoa(partNumber)},
			"uploadId":   {uploadID},
		},
		headers:      headers,
		expectStatus: []int{http.StatusOK},
	})
	if err != nil {
		return PartInfo{}, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return PartInfo{}, fmt.Errorf("s3: read UploadPartCopy response: %w", err)
	}
	if s3Err := checkInlineXMLError(body, resp.StatusCode, resp.Header.Get("X-Amz-Request-Id")); s3Err != nil {
		return PartInfo{}, s3Err
	}

	var res copyPartResult
	if err := xml.Unmarshal(body, &res); err != nil {
		return PartInfo{}, fmt.Errorf("s3: decode UploadPartCopy response: %w", err)
	}
	if res.ETag == "" {
		return PartInfo{}, fmt.Errorf("s3: UploadPartCopy %d returned empty ETag", partNumber)
	}
	var size int64
	if startByte >= 0 && endByte >= startByte {
		size = endByte - startByte + 1
	}
	return PartInfo{
		PartNumber:   partNumber,
		Size:         size,
		ETag:         res.ETag,
		LastModified: parseS3TimeOrZero(res.LastModified),
	}, nil
}

func (b *Bucket) completeMultipartUpload(ctx context.Context, key, uploadID string, parts []completedPart, ifMatch, ifNoneMatch string) (ObjectInfo, error) {
	payload, err := xml.Marshal(completeMultipartUploadRequest{Parts: parts})
	if err != nil {
		return ObjectInfo{}, fmt.Errorf("s3: encode CompleteMultipartUpload request: %w", err)
	}

	headers := make(http.Header)
	headers.Set("Content-Type", "application/xml")
	if ifMatch != "" {
		headers.Set("If-Match", ifMatch)
	}
	if ifNoneMatch != "" {
		headers.Set("If-None-Match", ifNoneMatch)
	}

	var payloadHash string
	if b.client.payloadSigning != PayloadUnsigned {
		payloadHash = sha256Hex(payload)
	}

	resp, err := b.client.do(ctx, requestSpec{
		method:        http.MethodPost,
		bucket:        b.name,
		key:           key,
		query:         url.Values{"uploadId": {uploadID}},
		headers:       headers,
		body:          bytes.NewReader(payload),
		contentLength: int64(len(payload)),
		payloadHash:   payloadHash,
		expectStatus:  []int{http.StatusOK},
	})
	if err != nil {
		return ObjectInfo{}, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return ObjectInfo{}, fmt.Errorf("s3: read CompleteMultipartUpload response: %w", err)
	}
	if s3Err := checkInlineXMLError(body, resp.StatusCode, resp.Header.Get("X-Amz-Request-Id")); s3Err != nil {
		return ObjectInfo{}, s3Err
	}

	var res completeMultipartUploadResult
	if len(body) > 0 {
		if err := xml.Unmarshal(body, &res); err != nil {
			return ObjectInfo{}, fmt.Errorf("s3: decode CompleteMultipartUpload response: %w", err)
		}
	}
	etag := res.ETag
	if etag == "" {
		etag = resp.Header.Get("ETag")
	}
	return ObjectInfo{
		Key:  key,
		ETag: etag,
	}, nil
}

// AbortUpload aborts an in-progress multipart upload by key and uploadID.
func (b *Bucket) AbortUpload(ctx context.Context, key, uploadID string) error {
	if err := b.validateKey(key); err != nil {
		return err
	}
	if uploadID == "" {
		return errors.New("s3: upload ID is required")
	}
	resp, err := b.client.do(ctx, requestSpec{
		method:       http.MethodDelete,
		bucket:       b.name,
		key:          key,
		query:        url.Values{"uploadId": {uploadID}},
		expectStatus: []int{http.StatusNoContent, http.StatusOK},
	})
	if err != nil {
		return err
	}
	drainBody(resp.Body)
	return resp.Body.Close()
}

// ListParts returns all uploaded parts for an in-progress multipart upload in
// ascending part-number order.
func (b *Bucket) ListParts(ctx context.Context, key, uploadID string) ([]PartInfo, error) {
	if err := b.validateKey(key); err != nil {
		return nil, err
	}
	if uploadID == "" {
		return nil, errors.New("s3: upload ID is required")
	}

	var (
		parts  []PartInfo
		marker string
	)
	for {
		q := url.Values{"uploadId": {uploadID}}
		if marker != "" {
			q.Set("part-number-marker", marker)
		}
		resp, err := b.client.do(ctx, requestSpec{
			method:       http.MethodGet,
			bucket:       b.name,
			key:          key,
			query:        q,
			expectStatus: []int{http.StatusOK},
		})
		if err != nil {
			return nil, err
		}

		var out listPartsResult
		decErr := xml.NewDecoder(resp.Body).Decode(&out)
		drainBody(resp.Body)
		_ = resp.Body.Close()
		if decErr != nil {
			return nil, fmt.Errorf("s3: decode ListParts response: %w", decErr)
		}

		for _, p := range out.Parts {
			parts = append(parts, PartInfo{
				PartNumber:   p.PartNumber,
				Size:         p.Size,
				ETag:         p.ETag,
				LastModified: parseS3TimeOrZero(p.LastModified),
			})
		}

		if !out.IsTruncated || out.NextPartNumberMarker == "" {
			return parts, nil
		}
		marker = out.NextPartNumberMarker
	}
}

// ListUploads iterates over in-progress multipart uploads in this bucket
// (useful for sweeping abandoned uploads).
func (b *Bucket) ListUploads(ctx context.Context, opts *ListUploadsOptions) iter.Seq2[UploadInfo, error] {
	return func(yield func(UploadInfo, error) bool) {
		if b.name == "" {
			yield(UploadInfo{}, errors.New("s3: bucket name is required"))
			return
		}

		var prefix, delimiter string
		var limit int
		if opts != nil {
			prefix = opts.Prefix
			delimiter = opts.Delimiter
			limit = opts.Limit
		}

		var keyMarker, uploadIDMarker string
		yielded := 0

		for {
			q := url.Values{
				"uploads":       {""},
				"encoding-type": {"url"},
			}
			if prefix != "" {
				q.Set("prefix", prefix)
			}
			if delimiter != "" {
				q.Set("delimiter", delimiter)
			}
			if keyMarker != "" {
				q.Set("key-marker", keyMarker)
			}
			if uploadIDMarker != "" {
				q.Set("upload-id-marker", uploadIDMarker)
			}
			if limit > 0 {
				rem := limit - yielded
				if rem <= 0 {
					return
				}
				if rem < 1000 {
					q.Set("max-uploads", strconv.Itoa(rem))
				}
			}

			resp, err := b.client.do(ctx, requestSpec{
				method:       http.MethodGet,
				bucket:       b.name,
				query:        q,
				expectStatus: []int{http.StatusOK},
			})
			if err != nil {
				yield(UploadInfo{}, err)
				return
			}

			var out listMultipartUploadsResult
			decErr := xml.NewDecoder(resp.Body).Decode(&out)
			drainBody(resp.Body)
			_ = resp.Body.Close()
			if decErr != nil {
				yield(UploadInfo{}, fmt.Errorf("s3: decode ListMultipartUploads response: %w", decErr))
				return
			}

			urlEncoded := out.EncodingType == "url"
			for _, u := range out.Uploads {
				key, err := decodeS3String(u.Key, urlEncoded)
				if err != nil {
					yield(UploadInfo{}, fmt.Errorf("s3: decode upload key %q: %w", u.Key, err))
					return
				}
				info := UploadInfo{
					Key:       key,
					UploadID:  u.UploadID,
					Initiated: parseS3TimeOrZero(u.Initiated),
				}
				if !yield(info, nil) {
					return
				}
				yielded++
				if limit > 0 && yielded >= limit {
					return
				}
			}

			if !out.IsTruncated || (out.NextKeyMarker == "" && out.NextUploadIDMarker == "") {
				return
			}
			nextKey, err := decodeS3String(out.NextKeyMarker, urlEncoded)
			if err != nil {
				yield(UploadInfo{}, fmt.Errorf("s3: decode next key marker: %w", err))
				return
			}
			keyMarker = nextKey
			uploadIDMarker = out.NextUploadIDMarker
		}
	}
}

func (b *Bucket) copyMultipart(ctx context.Context, srcBucket, srcKey, dstKey string, srcSize int64, opts *CopyOptions) (ObjectInfo, error) {
	var contentType string
	var metadata map[string]string
	var ifMatch, ifNoneMatch, sourceIfMatch string

	if opts != nil {
		ifMatch = opts.IfMatch
		ifNoneMatch = opts.IfNoneMatch
		sourceIfMatch = opts.SourceIfMatch
		if opts.ReplaceMetadata {
			contentType = opts.ContentType
			metadata = opts.Metadata
		}
	}
	if opts == nil || !opts.ReplaceMetadata {
		if srcInfo, err := b.client.Bucket(srcBucket).Stat(ctx, srcKey); err == nil {
			contentType = srcInfo.ContentType
			metadata = srcInfo.Metadata
		}
	}

	uploadID, err := b.createMultipartUpload(ctx, dstKey, contentType, metadata)
	if err != nil {
		return ObjectInfo{}, err
	}

	abort := func() {
		abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultAbortTimeout)
		defer cancel()
		_ = b.AbortUpload(abortCtx, dstKey, uploadID)
	}

	partSize := copyPartSize(srcSize, b.effectiveMinPartSize())
	var parts []completedPart
	partNum := 1
	for offset := int64(0); offset < srcSize; offset += partSize {
		end := offset + partSize - 1
		if end >= srcSize {
			end = srcSize - 1
		}
		p, err := b.uploadPartCopy(ctx, srcBucket, srcKey, dstKey, uploadID, partNum, offset, end, sourceIfMatch)
		if err != nil {
			abort()
			return ObjectInfo{}, err
		}
		parts = append(parts, completedPart{PartNumber: p.PartNumber, ETag: p.ETag})
		partNum++
	}

	info, err := b.completeMultipartUpload(ctx, dstKey, uploadID, parts, ifMatch, ifNoneMatch)
	if err != nil {
		abort()
		return ObjectInfo{}, err
	}
	info.Size = srcSize
	info.ContentType = contentType
	if len(metadata) > 0 {
		info.Metadata = make(map[string]string, len(metadata))
		for k, v := range metadata {
			info.Metadata[strings.ToLower(k)] = v
		}
	}
	return info, nil
}

func (b *Bucket) composeMultipart(ctx context.Context, dstKey string, sources []ComposeSource, opts *ComposeOptions) (ObjectInfo, error) {
	var contentType string
	var metadata map[string]string
	var ifMatch, ifNoneMatch string
	concurrency := 1
	if opts != nil {
		contentType = opts.ContentType
		metadata = opts.Metadata
		ifMatch = opts.IfMatch
		ifNoneMatch = opts.IfNoneMatch
		if opts.Concurrency > 1 {
			concurrency = opts.Concurrency
		}
	}

	uploadID, err := b.createMultipartUpload(ctx, dstKey, contentType, metadata)
	if err != nil {
		return ObjectInfo{}, err
	}

	abort := func() {
		abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultAbortTimeout)
		defer cancel()
		_ = b.AbortUpload(abortCtx, dstKey, uploadID)
	}

	parts := make([]completedPart, len(sources))
	if concurrency <= 1 {
		for i, src := range sources {
			srcBucket := src.Bucket
			if srcBucket == "" {
				srcBucket = b.name
			}
			p, err := b.uploadPartCopy(ctx, srcBucket, src.Key, dstKey, uploadID, i+1, -1, -1, src.IfMatch)
			if err != nil {
				abort()
				return ObjectInfo{}, err
			}
			parts[i] = completedPart{PartNumber: p.PartNumber, ETag: p.ETag}
		}
	} else {
		copyCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		sem := make(chan struct{}, concurrency)
		var (
			wg       sync.WaitGroup
			mu       sync.Mutex
			firstErr error
		)
		setErr := func(err error) {
			mu.Lock()
			if firstErr == nil {
				firstErr = err
				cancel()
			}
			mu.Unlock()
		}
	copyLoop:
		for i, src := range sources {
			select {
			case sem <- struct{}{}:
			case <-copyCtx.Done():
				break copyLoop
			}
			mu.Lock()
			failed := firstErr != nil
			mu.Unlock()
			if failed {
				<-sem
				break copyLoop
			}
			srcBucket := src.Bucket
			if srcBucket == "" {
				srcBucket = b.name
			}
			wg.Add(1)
			go func(idx int, bucket, key, srcIfMatch string) {
				defer wg.Done()
				defer func() { <-sem }()
				p, err := b.uploadPartCopy(copyCtx, bucket, key, dstKey, uploadID, idx+1, -1, -1, srcIfMatch)
				if err != nil {
					setErr(err)
					return
				}
				parts[idx] = completedPart{PartNumber: p.PartNumber, ETag: p.ETag}
			}(i, srcBucket, src.Key, src.IfMatch)
		}
		wg.Wait()
		if firstErr != nil {
			abort()
			return ObjectInfo{}, firstErr
		}
		if err := ctx.Err(); err != nil {
			abort()
			return ObjectInfo{}, err
		}
	}

	info, err := b.completeMultipartUpload(ctx, dstKey, uploadID, parts, ifMatch, ifNoneMatch)
	if err != nil {
		abort()
		return ObjectInfo{}, err
	}
	info.ContentType = contentType
	if len(metadata) > 0 {
		info.Metadata = make(map[string]string, len(metadata))
		for k, v := range metadata {
			info.Metadata[strings.ToLower(k)] = v
		}
	}
	return info, nil
}

func copyPartSize(srcSize int64, minPart int) int64 {
	const (
		defaultCopyChunk = int64(64 << 20) // 64 MiB
		maxParts         = int64(10000)
	)
	size := defaultCopyChunk
	if int64(minPart) > size {
		size = int64(minPart)
	}
	if srcSize/maxParts+1 > size {
		size = srcSize/maxParts + 1
	}
	// If srcSize is smaller than defaultCopyChunk (e.g. test threshold), use minPart.
	if srcSize <= size && int64(minPart) < size {
		size = int64(minPart)
	}
	return size
}
