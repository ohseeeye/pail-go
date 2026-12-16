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
