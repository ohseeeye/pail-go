package pail

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"testing"
)

func TestObjectWriterFastPathMultipartResumeCancel(t *testing.T) {
	f := newFakeS3()
	c := newTestClient(t, f, Options{})
	ctx := context.Background()
	if err := c.CreateBucket(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	b := c.Bucket("b")
	b.minPartSize = 1024 // 1 KiB for fast unit tests

	// 1. Small write <= PartSize uses PutObject fast path (no multipart calls).
	w, err := b.OpenWriter(ctx, "small.bin", &WriterOptions{
		PartSize:    1024,
		ContentType: "text/plain",
		Metadata:    map[string]string{"mode": "fast"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Cancel() }()
	if _, err := w.Write([]byte("exact-small")); err != nil {
		t.Fatal(err)
	}
	info, err := w.Commit()
	if err != nil {
		t.Fatalf("fast Commit: %v", err)
	}
	if f.putObjectCalls.Load() != 1 || f.uploadPartCalls.Load() != 0 {
		t.Fatalf("expected 1 PutObject and 0 UploadParts, got %d / %d", f.putObjectCalls.Load(), f.uploadPartCalls.Load())
	}
	if info.Size != 11 || info.Metadata["mode"] != "fast" {
		t.Fatalf("unexpected info: %+v", info)
	}
	if err := w.Cancel(); err != nil {
		t.Fatalf("Cancel after Commit: %v", err)
	}

	// 2. Multi-part concurrent streaming write.
	payload := bytes.Repeat([]byte("0123456789abcdef"), 250) // 4,000 bytes -> 4 parts
	w2, err := b.OpenWriter(ctx, "large.bin", &WriterOptions{
		PartSize:    1024,
		Concurrency: 3,
		ContentType: "application/octet-stream",
		Metadata:    map[string]string{"kind": "multi"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w2.Cancel() }()
	if _, err := io.Copy(w2, bytes.NewReader(payload)); err != nil {
		t.Fatal(err)
	}
	if w2.Size() != int64(len(payload)) {
		t.Fatalf("Size() = %d, want %d", w2.Size(), len(payload))
	}
	info2, err := w2.Commit()
	if err != nil {
		t.Fatalf("multipart Commit: %v", err)
	}
	if info2.Size != int64(len(payload)) || f.uploadPartCalls.Load() != 4 {
		t.Fatalf("multipart info=%+v parts=%d", info2, f.uploadPartCalls.Load())
	}
	rc, err := b.Get(ctx, "large.bin", nil)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if !bytes.Equal(got, payload) {
		t.Fatalf("multipart payload mismatch (got %d bytes)", len(got))
	}

	// 3. Pause + ResumeWriter + ListUploads.
	w3, err := b.OpenWriter(ctx, "resumed.bin", &WriterOptions{PartSize: 1024})
	if err != nil {
		t.Fatal(err)
	}
	uploadID := w3.ID()
	if uploadID == "" {
		t.Fatal("expected non-empty UploadID")
	}
	partA := bytes.Repeat([]byte("A"), 1024)
	partB := bytes.Repeat([]byte("B"), 1024)
	if _, err := w3.Write(partA); err != nil {
		t.Fatal(err)
	}
	if _, err := w3.Write(partB); err != nil {
		t.Fatal(err)
	}
	if err := w3.Close(); err != nil {
		t.Fatalf("Close paused writer: %v", err)
	}

	var activeUploads []UploadInfo
	for u, err := range b.ListUploads(ctx, nil) {
		if err != nil {
			t.Fatal(err)
		}
		activeUploads = append(activeUploads, u)
	}
	if len(activeUploads) != 1 || activeUploads[0].UploadID != uploadID || activeUploads[0].Key != "resumed.bin" {
		t.Fatalf("ListUploads = %+v", activeUploads)
	}

	resumed, err := b.ResumeWriter(ctx, "resumed.bin", uploadID, &WriterOptions{PartSize: 1024})
	if err != nil {
		t.Fatalf("ResumeWriter: %v", err)
	}
	if resumed.Size() != 2048 {
		t.Fatalf("resumed.Size() = %d, want 2048", resumed.Size())
	}
	partC := []byte("tail-bytes")
	if _, err := resumed.Write(partC); err != nil {
		t.Fatal(err)
	}
	resumedInfo, err := resumed.Commit()
	if err != nil {
		t.Fatalf("resumed Commit: %v", err)
	}
	if resumedInfo.Size != int64(len(partA)+len(partB)+len(partC)) {
		t.Fatalf("resumedInfo.Size = %d", resumedInfo.Size)
	}
	rc, err = b.Get(ctx, "resumed.bin", nil)
	if err != nil {
		t.Fatal(err)
	}
	got, _ = io.ReadAll(rc)
	_ = rc.Close()
	wantResumed := append(append(slices.Clone(partA), partB...), partC...)
	if !bytes.Equal(got, wantResumed) {
		t.Fatalf("resumed body mismatch")
	}

	// 4. Pausing with < minPartSize buffered returns ErrPartTooSmall; Cancel cleans up.
	wSmall, err := b.OpenWriter(ctx, "short-pause.bin", &WriterOptions{PartSize: 1024, ForceMultipart: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wSmall.Write([]byte("too-short")); err != nil {
		t.Fatal(err)
	}
	if err := wSmall.Close(); !errors.Is(err, ErrPartTooSmall) {
		t.Fatalf("expected ErrPartTooSmall on Close, got %v", err)
	}
	if err := wSmall.Cancel(); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if err := wSmall.Cancel(); err != nil {
		t.Fatalf("second Cancel: %v", err)
	}
	for u, err := range b.ListUploads(ctx, nil) {
		t.Fatalf("expected no active uploads, found %+v (err=%v)", u, err)
	}
}
