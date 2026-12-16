// Package pail provides a focused, object-store-agnostic S3 client designed
// for OCI registries and blob-oriented workloads across AWS S3, Google Cloud
// Storage (XML API), Cloudflare R2, MinIO / pgsty/silo, and pail.
//
// The module has no third-party runtime dependencies and builds on Go standard
// library primitives ([io.Reader], [io.Writer], [iter.Seq2], [net/http]).
//
// # Client, Bucket, and Auth
//
// Construct a [Client] with an [auth.Authorizer] from the [github.com/ohseeeye/pail-go/auth]
// subpackage, then obtain a lightweight bucket-scoped [*Bucket] handle:
//
//	client, err := pail.New(&pail.Options{
//	    Endpoint: "https://s3.us-east-1.amazonaws.com",
//	    Auth:     auth.NewSigV4(auth.DefaultAWS("us-east-1"), "us-east-1", nil),
//	})
//	b := client.Bucket("my-registry-blobs")
//
// For Google Cloud Storage on GKE, Cloud Run, or GCE without static HMAC keys,
// pass [auth.Bearer] backed by [auth.GCEMetadata]:
//
//	client, err := pail.New(&pail.Options{
//	    Endpoint: "https://storage.googleapis.com",
//	    Auth:     auth.Bearer(auth.GCEMetadata(nil)),
//	})
//
// # Streaming & Resumable Uploads
//
// [Bucket.OpenWriter] returns an [ObjectWriter] modeled after OCI's BlobWriter.
// Uploads up to PartSize (default 8 MiB) commit via a single PutObject; larger
// uploads transition lazily to fixed-size multipart uploads with optional
// concurrency. Call [ObjectWriter.Close] to pause without aborting and resume
// later via [Bucket.ResumeWriter]. Always pair with `defer w.Cancel()` (a no-op
// after [ObjectWriter.Commit]).
//
// # Errors
//
// S3 wire errors decode into [*Error] and match package sentinel errors via
// [errors.Is] ([ErrNotFound], [ErrPreconditionFailed], [ErrAccessDenied],
// [ErrInvalidRange], and others).
package pail
