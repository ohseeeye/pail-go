package pail

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/ohseeeye/pail-go/internal/s3uri"
)

type copyObjectResult struct {
	ETag         string `xml:"ETag"`
	LastModified string `xml:"LastModified"`
}

// Copy copies an object server-side from srcKey to dstKey within this bucket
// (or from [CopyOptions.SourceBucket] when set).
// Objects larger than [MaxSingleCopySize] automatically fall back to multipart
// UploadPartCopy.
func (b *Bucket) Copy(ctx context.Context, srcKey, dstKey string, opts *CopyOptions) (ObjectInfo, error) {
	if err := b.validateKey(srcKey); err != nil {
		return ObjectInfo{}, err
	}
	if err := b.validateKey(dstKey); err != nil {
		return ObjectInfo{}, err
	}

	srcBucket := b.name
	if opts != nil && opts.SourceBucket != "" {
		srcBucket = opts.SourceBucket
	}

	// Test hook: when maxSingleCopySize is explicitly lowered below 5 GiB,
	// stat first so callers/tests can exercise UploadPartCopy on small objects.
	if b.maxSingleCopySize > 0 {
		srcInfo, err := b.client.Bucket(srcBucket).Stat(ctx, srcKey)
		if err != nil {
			return ObjectInfo{}, err
		}
		if srcInfo.Size > b.maxSingleCopySize {
			return b.copyMultipart(ctx, srcBucket, srcKey, dstKey, srcInfo.Size, opts)
		}
	}

	info, err := b.copySingle(ctx, srcBucket, srcKey, dstKey, opts)
	if err == nil {
		return info, nil
	}

	// If the server rejected CopyObject because the source exceeds 5 GiB,
	// stat the source and switch to multipart UploadPartCopy.
	var s3Err *Error
	if errors.As(err, &s3Err) && (s3Err.Code == "InvalidRequest" || s3Err.Code == "EntityTooLarge") {
		srcInfo, statErr := b.client.Bucket(srcBucket).Stat(ctx, srcKey)
		if statErr == nil && srcInfo.Size > b.singleCopyLimit() {
			return b.copyMultipart(ctx, srcBucket, srcKey, dstKey, srcInfo.Size, opts)
		}
	}
	return ObjectInfo{}, err
}

func (b *Bucket) singleCopyLimit() int64 {
	if b.maxSingleCopySize > 0 {
		return b.maxSingleCopySize
	}
	return MaxSingleCopySize
}

func (b *Bucket) copySingle(ctx context.Context, srcBucket, srcKey, dstKey string, opts *CopyOptions) (ObjectInfo, error) {
	headers := copyOptionHeaders(srcBucket, srcKey, opts)
	resp, err := b.client.do(ctx, requestSpec{
		method:       http.MethodPut,
		bucket:       b.name,
		key:          dstKey,
		headers:      headers,
		expectStatus: []int{http.StatusOK},
	})
	if err != nil {
		return ObjectInfo{}, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return ObjectInfo{}, fmt.Errorf("s3: read CopyObject response: %w", err)
	}
	if s3Err := checkInlineXMLError(body, resp.StatusCode, resp.Header.Get("X-Amz-Request-Id")); s3Err != nil {
		return ObjectInfo{}, s3Err
	}

	var res copyObjectResult
	if len(body) > 0 {
		if err := xml.Unmarshal(body, &res); err != nil {
			return ObjectInfo{}, fmt.Errorf("s3: decode CopyObject response: %w", err)
		}
	}

	info := ObjectInfo{
		Key:          dstKey,
		ETag:         res.ETag,
		LastModified: parseS3TimeOrZero(res.LastModified),
	}
	if opts != nil && opts.ReplaceMetadata {
		info.ContentType = opts.ContentType
		if len(opts.Metadata) > 0 {
			info.Metadata = make(map[string]string, len(opts.Metadata))
			for k, v := range opts.Metadata {
				info.Metadata[strings.ToLower(k)] = v
			}
		}
	}
	return info, nil
}

// Move copies srcKey to dstKey within this bucket and deletes srcKey.
// Because S3 does not provide atomic renames, Move is a convenience wrapper
// around Copy followed by Delete.
func (b *Bucket) Move(ctx context.Context, srcKey, dstKey string, opts *CopyOptions) (ObjectInfo, error) {
	if err := b.validateKey(srcKey); err != nil {
		return ObjectInfo{}, err
	}
	if err := b.validateKey(dstKey); err != nil {
		return ObjectInfo{}, err
	}
	sameBucket := opts == nil || opts.SourceBucket == "" || opts.SourceBucket == b.name
	if sameBucket && srcKey == dstKey && (opts == nil || !opts.ReplaceMetadata) {
		return b.Stat(ctx, srcKey)
	}

	info, err := b.Copy(ctx, srcKey, dstKey, opts)
	if err != nil {
		return ObjectInfo{}, err
	}

	srcBucket := b.name
	if opts != nil && opts.SourceBucket != "" {
		srcBucket = opts.SourceBucket
	}
	if srcBucket != b.name || srcKey != dstKey {
		if err := b.client.Bucket(srcBucket).Delete(ctx, srcKey); err != nil {
			return info, fmt.Errorf("s3: delete source after copy: %w", err)
		}
	}
	return info, nil
}

// Compose assembles dstKey server-side by concatenating sources in order.
//
// When sources has a single element, Compose takes the single-request CopyObject
// fast path via [Bucket.Copy]. When sources has multiple elements, Compose uses
// S3 multipart UploadPartCopy; per S3 rules, every non-final source object must
// be at least [MinPartSize] (5 MiB) (and Cloudflare R2 additionally requires
// non-final parts to have identical sizes).
//
// Note that S3 CopyObject and UploadPartCopy responses do not include the
// resulting object's byte length, so the returned [ObjectInfo.Size] may be zero.
func (b *Bucket) Compose(ctx context.Context, dstKey string, sources []ComposeSource, opts *ComposeOptions) (ObjectInfo, error) {
	if err := b.validateKey(dstKey); err != nil {
		return ObjectInfo{}, err
	}
	if len(sources) == 0 {
		return ObjectInfo{}, errors.New("s3: compose requires at least one source")
	}
	if len(sources) > maxMultipartParts {
		return ObjectInfo{}, fmt.Errorf("s3: compose exceeds maximum of %d sources", maxMultipartParts)
	}
	for i, src := range sources {
		if src.Key == "" {
			return ObjectInfo{}, fmt.Errorf("s3: compose source %d key is required", i)
		}
	}

	if len(sources) == 1 {
		copyOpts := &CopyOptions{
			SourceBucket:  sources[0].Bucket,
			SourceIfMatch: sources[0].IfMatch,
		}
		if opts != nil {
			copyOpts.IfMatch = opts.IfMatch
			copyOpts.IfNoneMatch = opts.IfNoneMatch
			if opts.ContentType != "" || len(opts.Metadata) > 0 {
				copyOpts.ReplaceMetadata = true
				copyOpts.ContentType = opts.ContentType
				copyOpts.Metadata = opts.Metadata
			}
		}
		return b.Copy(ctx, sources[0].Key, dstKey, copyOpts)
	}

	return b.composeMultipart(ctx, dstKey, sources, opts)
}

func copySourceHeader(srcBucket, srcKey string) string {
	return "/" + s3uri.Encode(srcBucket, true) + "/" + s3uri.Encode(srcKey, false)
}

func copyOptionHeaders(srcBucket, srcKey string, opts *CopyOptions) http.Header {
	h := make(http.Header)
	h.Set("X-Amz-Copy-Source", copySourceHeader(srcBucket, srcKey))
	if opts == nil {
		return h
	}
	if opts.ReplaceMetadata {
		h.Set("X-Amz-Metadata-Directive", "REPLACE")
		if opts.ContentType != "" {
			h.Set("Content-Type", opts.ContentType)
		}
		for k, v := range opts.Metadata {
			h.Set("X-Amz-Meta-"+strings.ToLower(k), v)
		}
	}
	if opts.IfMatch != "" {
		h.Set("If-Match", opts.IfMatch)
	}
	if opts.IfNoneMatch != "" {
		h.Set("If-None-Match", opts.IfNoneMatch)
	}
	if opts.SourceIfMatch != "" {
		h.Set("X-Amz-Copy-Source-If-Match", opts.SourceIfMatch)
	}
	return h
}

// checkInlineXMLError detects an S3 <Error> XML document returned inside an
// HTTP 200 OK response (which S3 can emit for CopyObject and CompleteMultipartUpload).
func checkInlineXMLError(body []byte, statusCode int, requestID string) error {
	var root struct {
		XMLName   xml.Name
		Code      string `xml:"Code"`
		Message   string `xml:"Message"`
		RequestID string `xml:"RequestId"`
		Resource  string `xml:"Resource"`
	}
	if xml.Unmarshal(body, &root) == nil && root.XMLName.Local == "Error" {
		if root.RequestID != "" {
			requestID = root.RequestID
		}
		return &Error{
			StatusCode: statusCode,
			Code:       root.Code,
			Message:    root.Message,
			RequestID:  requestID,
			Resource:   root.Resource,
		}
	}
	return nil
}
