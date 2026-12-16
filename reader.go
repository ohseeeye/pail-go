package pail

import "io"

// ObjectReader streams the content of an S3 object along with its metadata.
// Unlike lazy S3 clients, [Bucket.Get] and [Bucket.GetRange] validate the HTTP
// response before returning an ObjectReader, so missing keys and access errors
// fail immediately.
type ObjectReader interface {
	io.ReadCloser

	// Info returns the object metadata parsed from the response headers.
	Info() ObjectInfo
}

type objectReader struct {
	io.ReadCloser
	info ObjectInfo
}

func (r *objectReader) Info() ObjectInfo {
	return r.info
}

// limitedReadCloser limits reads on a full HTTP response while preserving
// ownership of its underlying Close method (used when a server ignores Range).
type limitedReadCloser struct {
	io.LimitedReader
	io.Closer
}
