package pail

import (
	"context"
	"errors"
	"io"
	"testing"
)

func TestCopyMoveAndInline200Error(t *testing.T) {
	f := newFakeS3()
	c := newTestClient(t, f, Options{})
	ctx := context.Background()
	if err := c.CreateBucket(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	b := c.Bucket("b")

	srcKey := "dir/space + src.bin"
	if _, err := b.PutBytes(ctx, srcKey, []byte("payload-bytes"), &PutOptions{
		ContentType: "application/octet-stream",
		Metadata:    map[string]string{"origin": "unit"},
	}); err != nil {
		t.Fatal(err)
	}

	// Same-bucket Copy preserves metadata.
	if _, err := b.Copy(ctx, srcKey, "copied.bin", nil); err != nil {
		t.Fatalf("Copy: %v", err)
	}
	st, err := b.Stat(ctx, "copied.bin")
	if err != nil || st.Metadata["origin"] != "unit" || st.ContentType != "application/octet-stream" {
		t.Fatalf("copied stat = %+v, %v", st, err)
	}

	// Copy with ReplaceMetadata.
	if _, err := b.Copy(ctx, srcKey, "replaced.bin", &CopyOptions{
		ReplaceMetadata: true,
		ContentType:     "text/plain",
		Metadata:        map[string]string{"fresh": "yes"},
	}); err != nil {
		t.Fatalf("Copy replace: %v", err)
	}
	st, err = b.Stat(ctx, "replaced.bin")
	if err != nil || st.Metadata["fresh"] != "yes" || st.Metadata["origin"] != "" || st.ContentType != "text/plain" {
		t.Fatalf("replaced stat = %+v, %v", st, err)
	}

	// Move deletes source.
	if _, err := b.Move(ctx, "replaced.bin", "moved.bin", nil); err != nil {
		t.Fatalf("Move: %v", err)
	}
	if _, err := b.Stat(ctx, "replaced.bin"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected source deleted after Move, got %v", err)
	}
	if _, err := b.Stat(ctx, "moved.bin"); err != nil {
		t.Fatalf("expected dst present after Move: %v", err)
	}

	// Multipart UploadPartCopy triggered via maxSingleCopySize threshold.
	b.minPartSize = 4
	b.maxSingleCopySize = 5
	mpInfo, err := b.Copy(ctx, srcKey, "mp-copy.bin", nil)
	if err != nil {
		t.Fatalf("multipart Copy: %v", err)
	}
	if mpInfo.Size != int64(len("payload-bytes")) {
		t.Fatalf("mpInfo.Size = %d", mpInfo.Size)
	}
	rc, err := b.Get(ctx, "mp-copy.bin", nil)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(got) != "payload-bytes" {
		t.Fatalf("mp-copy body = %q", got)
	}

	// S3 HTTP 200 OK with inline <Error> XML body is surfaced as *Error.
	b.maxSingleCopySize = 0
	f.inlineCopyErr = true
	if _, err := b.Copy(ctx, srcKey, "fail.bin", nil); err == nil {
		t.Fatal("expected inline 200 XML error")
	} else {
		var s3Err *Error
		if !errors.As(err, &s3Err) || s3Err.Code != "InternalError" {
			t.Fatalf("unexpected error: %v", err)
		}
	}
}

func TestComposeAndSourceIfMatch(t *testing.T) {
	f := newFakeS3()
	c := newTestClient(t, f, Options{})
	ctx := context.Background()
	if err := c.CreateBucket(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	b := c.Bucket("b")

	p1, err := b.PutBytes(ctx, "chunks/1", []byte("alpha-"), nil)
	if err != nil {
		t.Fatal(err)
	}
	p2, err := b.PutBytes(ctx, "chunks/2", []byte("beta-"), nil)
	if err != nil {
		t.Fatal(err)
	}
	p3, err := b.PutBytes(ctx, "chunks/3", []byte("gamma"), nil)
	if err != nil {
		t.Fatal(err)
	}

	// Copy with SourceIfMatch: stale ETag rejected, matching succeeds.
	if _, err := b.Copy(ctx, "chunks/1", "bad-copy", &CopyOptions{SourceIfMatch: `"stale"`}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("Copy stale SourceIfMatch: got %v, want ErrPreconditionFailed", err)
	}
	if _, err := b.Copy(ctx, "chunks/1", "good-copy", &CopyOptions{SourceIfMatch: p1.ETag, IfNoneMatch: "*"}); err != nil {
		t.Fatalf("Copy matching SourceIfMatch: %v", err)
	}

	// Compose single source takes CopyObject fast path and enforces preconditions.
	if _, err := b.Compose(ctx, "single.bin", []ComposeSource{{Key: "chunks/1", IfMatch: p1.ETag}}, &ComposeOptions{
		ContentType: "application/octet-stream",
		Metadata:    map[string]string{"mode": "single"},
		IfNoneMatch: "*",
	}); err != nil {
		t.Fatalf("Compose single: %v", err)
	}
	if _, err := b.Compose(ctx, "single.bin", []ComposeSource{{Key: "chunks/1", IfMatch: p1.ETag}}, &ComposeOptions{
		IfNoneMatch: "*",
	}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("Compose single duplicate IfNoneMatch=*: got %v, want ErrPreconditionFailed", err)
	}
	st, err := b.Stat(ctx, "single.bin")
	if err != nil || st.ContentType != "application/octet-stream" || st.Metadata["mode"] != "single" {
		t.Fatalf("single stat = %+v, %v", st, err)
	}

	// Compose multiple sources sequentially and concurrently.
	sources := []ComposeSource{
		{Key: "chunks/1", IfMatch: p1.ETag},
		{Key: "chunks/2", IfMatch: p2.ETag},
		{Key: "chunks/3", IfMatch: p3.ETag},
	}
	for _, tc := range []struct {
		key         string
		concurrency int
	}{
		{"seq.bin", 1},
		{"par.bin", 3},
	} {
		if _, err := b.Compose(ctx, tc.key, sources, &ComposeOptions{
			ContentType: "application/octet-stream",
			Metadata:    map[string]string{"kind": tc.key},
			IfNoneMatch: "*",
			Concurrency: tc.concurrency,
		}); err != nil {
			t.Fatalf("Compose %s: %v", tc.key, err)
		}
		rc, err := b.Get(ctx, tc.key, nil)
		if err != nil {
			t.Fatal(err)
		}
		got, _ := io.ReadAll(rc)
		_ = rc.Close()
		if string(got) != "alpha-beta-gamma" {
			t.Fatalf("%s body = %q", tc.key, got)
		}
		if rc.Info().ContentType != "application/octet-stream" || rc.Info().Metadata["kind"] != tc.key {
			t.Fatalf("%s info = %+v", tc.key, rc.Info())
		}
	}

	// Destination IfNoneMatch=* rejects overwrite and aborts multipart upload.
	if _, err := b.Compose(ctx, "par.bin", sources, &ComposeOptions{IfNoneMatch: "*", Concurrency: 2}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("Compose multi IfNoneMatch=*: got %v, want ErrPreconditionFailed", err)
	}

	// Source IfMatch mismatch rejects and aborts multipart upload.
	badSources := []ComposeSource{
		{Key: "chunks/1", IfMatch: p1.ETag},
		{Key: "chunks/2", IfMatch: `"wrong"`},
	}
	if _, err := b.Compose(ctx, "fail.bin", badSources, &ComposeOptions{Concurrency: 2}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("Compose stale source ETag: got %v, want ErrPreconditionFailed", err)
	}
	for u, err := range b.ListUploads(ctx, nil) {
		if err != nil {
			t.Fatal(err)
		}
		t.Fatalf("expected aborted upload to be cleaned up, found %+v", u)
	}

	// Validation errors.
	if _, err := b.Compose(ctx, "empty.bin", nil, nil); err == nil {
		t.Fatal("expected error for empty sources")
	}
	if _, err := b.Compose(ctx, "empty-key.bin", []ComposeSource{{Key: ""}}, nil); err == nil {
		t.Fatal("expected error for empty source key")
	}
}
