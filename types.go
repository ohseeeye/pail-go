package pail

import "time"

// BucketInfo describes a bucket returned by [Client.ListBuckets].
type BucketInfo struct {
	Name    string
	Created time.Time
}

// ObjectInfo describes an object's metadata.
type ObjectInfo struct {
	Key          string
	Size         int64
	ETag         string
	ContentType  string
	LastModified time.Time
	Metadata     map[string]string
}

// ListEntry is a single item yielded by [Bucket.List].
// When IsPrefix is true, Key holds a common prefix (simulated directory)
// produced by [ListOptions.Delimiter] and Size/ETag/LastModified are zero.
type ListEntry struct {
	ObjectInfo
	IsPrefix bool
}

// ListOptions configures [Bucket.List].
type ListOptions struct {
	// Prefix restricts results to keys beginning with this prefix.
	Prefix string

	// Delimiter groups keys sharing a prefix up to the delimiter into
	// [ListEntry] values with IsPrefix set to true.
	Delimiter string

	// StartAfter returns keys lexically after this key.
	StartAfter string

	// Limit caps the total number of entries yielded. Zero or negative means all.
	Limit int

	// PageSize sets the maximum keys requested per ListObjectsV2 HTTP call (1..1000).
	PageSize int
}

// GetOptions configures [Bucket.Get] and [Bucket.GetRange].
type GetOptions struct {
	// IfMatch succeeds only if the object's ETag matches.
	IfMatch string

	// IfNoneMatch succeeds only if the object's ETag does not match.
	IfNoneMatch string
}

// PutOptions configures [Bucket.Put] and [Bucket.PutBytes].
type PutOptions struct {
	// ContentType sets the object's Content-Type header.
	ContentType string

	// Metadata sets user-defined x-amz-meta-* headers.
	Metadata map[string]string

	// Size provides the exact byte length of the reader when known.
	// Negative (or zero with a non-empty reader) treats size as unknown.
	Size int64

	// IfNoneMatch sets the HTTP If-None-Match header (use "*" to create only if absent).
	IfNoneMatch string

	// IfMatch sets the HTTP If-Match header for compare-and-swap overwrites.
	IfMatch string

	// PartSize overrides the multipart part size when Put streams via multipart upload.
	PartSize int

	// Concurrency overrides the parallel part upload concurrency when streaming.
	Concurrency int
}

// WriterOptions configures [Bucket.OpenWriter] and [Bucket.ResumeWriter].
type WriterOptions struct {
	// ContentType sets the object's Content-Type header on creation.
	ContentType string

	// Metadata sets user-defined x-amz-meta-* headers on creation.
	Metadata map[string]string

	// IfNoneMatch sets the HTTP If-None-Match header on finalization.
	IfNoneMatch string

	// IfMatch sets the HTTP If-Match header on finalization.
	IfMatch string

	// PartSize is the fixed buffer/part size in bytes for multipart uploads.
	// Defaults to [DefaultPartSize] (8 MiB); minimum is [MinPartSize] (5 MiB).
	PartSize int

	// Concurrency controls how many UploadPart requests may run in parallel.
	// Zero or 1 uploads parts sequentially.
	Concurrency int

	// ForceMultipart initiates a multipart upload immediately rather than
	// taking the single-PutObject fast path for small objects.
	ForceMultipart bool
}

// CopyOptions configures [Bucket.Copy] and [Bucket.Move].
type CopyOptions struct {
	// SourceBucket optionally overrides the source bucket for cross-bucket copies.
	// When empty, the destination bucket is used.
	SourceBucket string

	// ReplaceMetadata replaces source metadata/content-type with the values below
	// instead of preserving the source object's metadata.
	ReplaceMetadata bool

	// ContentType is used when ReplaceMetadata is true.
	ContentType string

	// Metadata is used when ReplaceMetadata is true.
	Metadata map[string]string

	// IfMatch / IfNoneMatch apply conditional preconditions on the destination.
	IfMatch     string
	IfNoneMatch string

	// SourceIfMatch sets X-Amz-Copy-Source-If-Match so the copy succeeds only
	// if the source object's ETag matches.
	SourceIfMatch string
}

// ComposeSource identifies a source object to copy as one part in [Bucket.Compose].
type ComposeSource struct {
	// Bucket optionally overrides the source bucket. When empty, the
	// destination bucket is used.
	Bucket string

	// Key is the source object key. Required.
	Key string

	// IfMatch sets X-Amz-Copy-Source-If-Match so the copy succeeds only if the
	// source object's ETag matches.
	IfMatch string
}

// ComposeOptions configures [Bucket.Compose].
type ComposeOptions struct {
	// ContentType sets the destination object's Content-Type header.
	ContentType string

	// Metadata sets user-defined x-amz-meta-* headers on the destination object.
	Metadata map[string]string

	// IfMatch / IfNoneMatch apply conditional preconditions on the destination.
	IfMatch     string
	IfNoneMatch string

	// Concurrency controls how many UploadPartCopy requests run in parallel
	// when composing multiple sources. Zero or 1 runs sequentially.
	Concurrency int
}

// DeleteOptions configures [Bucket.DeleteMany].
type DeleteOptions struct {
	// FallbackSingleDelete falls back to concurrent single DeleteObject requests
	// if the server returns ErrUnsupported for batch POST /?delete.
	FallbackSingleDelete bool

	// Concurrency controls parallelism when FallbackSingleDelete is triggered.
	Concurrency int
}

// DeleteError reports a per-key failure returned by [Bucket.DeleteMany].
type DeleteError struct {
	Key     string
	Code    string
	Message string
}

// PresignOptions configures [Bucket.PresignGet], [Bucket.PresignHead], and [Bucket.PresignPut].
type PresignOptions struct {
	// ResponseContentType overrides Content-Type on presigned GET responses.
	ResponseContentType string

	// ResponseContentDisposition overrides Content-Disposition on presigned GET responses.
	ResponseContentDisposition string

	// ContentType constrains Content-Type on presigned PUT requests.
	ContentType string
}

// UploadInfo describes an in-progress multipart upload.
type UploadInfo struct {
	Key       string
	UploadID  string
	Initiated time.Time
}

// ListUploadsOptions configures [Bucket.ListUploads].
type ListUploadsOptions struct {
	Prefix    string
	Delimiter string
	Limit     int
}

// PartInfo describes an uploaded part within a multipart upload.
type PartInfo struct {
	PartNumber   int
	Size         int64
	ETag         string
	LastModified time.Time
}
