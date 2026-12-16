package pail

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/ohseeeye/pail-go/auth"
)

func TestBucketAndObjectCRUD(t *testing.T) {
	fake := newFakeS3()
	fake.requireAuth = "AWS4-HMAC-SHA256 "
	fake.requireSHA = true

	client := newTestClient(t, fake, Options{})
	ctx := context.Background()

	if err := client.HeadBucket(ctx, "blobs"); !errors.Is(err, ErrBucketNotFound) {
		t.Fatalf("expected ErrBucketNotFound, got %v", err)
	}
	if err := client.CreateBucket(ctx, "blobs"); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	if err := client.CreateBucket(ctx, "blobs"); !errors.Is(err, ErrBucketExists) {
		t.Fatalf("expected ErrBucketExists, got %v", err)
	}
	if err := client.HeadBucket(ctx, "blobs"); err != nil {
		t.Fatalf("HeadBucket: %v", err)
	}
	buckets, err := client.ListBuckets(ctx)
	if err != nil || len(buckets) != 1 || buckets[0].Name != "blobs" {
		t.Fatalf("ListBuckets = %+v, %v", buckets, err)
	}

	b := client.Bucket("blobs")
	key := "nested/space + percent%/hello~world.txt"

	if _, err := b.Stat(ctx, key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound on Stat, got %v", err)
	}
	if _, err := b.Get(ctx, key, nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound on Get, got %v", err)
	}

	putInfo, err := b.PutBytes(ctx, key, []byte("hello world"), &PutOptions{
		ContentType: "text/plain",
		Metadata:    map[string]string{"Owner": "alice"},
		IfNoneMatch: "*",
	})
	if err != nil {
		t.Fatalf("PutBytes: %v", err)
	}
	if putInfo.Size != 11 || putInfo.ETag == "" || putInfo.Metadata["owner"] != "alice" {
		t.Fatalf("unexpected putInfo: %+v", putInfo)
	}
	if gotPath := fake.lastReqPath; gotPath != "/blobs/nested/space%20%2B%20percent%25/hello~world.txt" {
		t.Fatalf("unexpected escaped path: %q", gotPath)
	}

	if _, err := b.PutBytes(ctx, key, []byte("dup"), &PutOptions{IfNoneMatch: "*"}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed, got %v", err)
	}
	putInfo2, err := b.PutBytes(ctx, key, []byte("0123456789abcdef"), &PutOptions{
		ContentType: "application/octet-stream",
		Metadata:    map[string]string{"rev": "2"},
		IfMatch:     putInfo.ETag,
	})
	if err != nil {
		t.Fatalf("conditional PutBytes: %v", err)
	}

	statInfo, err := b.Stat(ctx, key)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if statInfo.Size != 16 || statInfo.ETag != putInfo2.ETag || statInfo.Metadata["rev"] != "2" || statInfo.ContentType != "application/octet-stream" {
		t.Fatalf("unexpected statInfo: %+v", statInfo)
	}

	rc, err := b.Get(ctx, key, nil)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || string(got) != "0123456789abcdef" || rc.Info().Size != 16 {
		t.Fatalf("Get = %q (%+v), err=%v", got, rc.Info(), err)
	}

	// Range reads (206, open-ended, empty, invalid, and 200 fallback).
	rc, err = b.GetRange(ctx, key, 4, 10, nil)
	if err != nil {
		t.Fatalf("GetRange: %v", err)
	}
	got, err = io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || string(got) != "456789" || rc.Info().Size != 16 {
		t.Fatalf("GetRange [4,10) = %q (%+v), err=%v", got, rc.Info(), err)
	}

	rc, err = b.GetRange(ctx, key, 10, -1, nil)
	if err != nil {
		t.Fatalf("GetRange open-ended: %v", err)
	}
	got, err = io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || string(got) != "abcdef" {
		t.Fatalf("GetRange [10,-1) = %q, err=%v", got, err)
	}

	rc, err = b.GetRange(ctx, key, 5, 5, nil)
	if err != nil {
		t.Fatalf("GetRange empty: %v", err)
	}
	got, err = io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || len(got) != 0 || rc.Info().Size != 16 {
		t.Fatalf("GetRange empty = %q (%+v), err=%v", got, rc.Info(), err)
	}

	if _, err := b.GetRange(ctx, key, 10, 5, nil); !errors.Is(err, ErrInvalidRange) {
		t.Fatalf("expected ErrInvalidRange, got %v", err)
	}

	fake.ignoreRange = true
	rc, err = b.GetRange(ctx, key, 2, 6, nil)
	if err != nil {
		t.Fatalf("GetRange 200 fallback: %v", err)
	}
	got, err = io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || string(got) != "2345" {
		t.Fatalf("GetRange 200 fallback = %q, err=%v", got, err)
	}
	fake.ignoreRange = false

	// Put with *bytes.Buffer and PayloadSigned with unbuffered stream.
	if _, err := b.Put(ctx, "buf.txt", bytes.NewBufferString("from buffer"), nil); err != nil {
		t.Fatalf("Put bytes.Buffer: %v", err)
	}
	signedClient := newTestClient(t, fake, Options{PayloadSigning: PayloadSigned})
	if _, err := signedClient.Bucket("blobs").Put(ctx, "stream.txt", io.NopCloser(strings.NewReader("streamed")), nil); err != nil {
		t.Fatalf("Put PayloadSigned: %v", err)
	}

	if err := client.DeleteBucket(ctx, "blobs"); !errors.Is(err, ErrBucketNotEmpty) {
		t.Fatalf("expected ErrBucketNotEmpty, got %v", err)
	}
	for _, k := range []string{key, "buf.txt", "stream.txt", "does-not-exist"} {
		if err := b.Delete(ctx, k); err != nil {
			t.Fatalf("Delete(%q): %v", k, err)
		}
	}
	if err := client.DeleteBucket(ctx, "blobs"); err != nil {
		t.Fatalf("DeleteBucket: %v", err)
	}
}

func TestPayloadAutoStreamingBehavior(t *testing.T) {
	fake := newFakeS3()
	client := newTestClient(t, fake, Options{})
	ctx := context.Background()
	if err := client.CreateBucket(ctx, "b"); err != nil {
		t.Fatal(err)
	}

	// Known small size + non-seekable reader streams directly with UNSIGNED-PAYLOAD.
	if _, err := client.Bucket("b").Put(ctx, "k", io.NopCloser(strings.NewReader("hello")), &PutOptions{Size: 5}); err != nil {
		t.Fatal(err)
	}
	if got := fake.lastReqHdr.Get("X-Amz-Content-Sha256"); got != auth.UnsignedPayload {
		t.Fatalf("got X-Amz-Content-Sha256 = %q, want %q", got, auth.UnsignedPayload)
	}

	// Unknown-size small reader buffers through ObjectWriter fast path and hashes SHA-256.
	if _, err := client.Bucket("b").Put(ctx, "k2", io.NopCloser(strings.NewReader("hello")), nil); err != nil {
		t.Fatal(err)
	}
	if got := fake.lastReqHdr.Get("X-Amz-Content-Sha256"); got != sha256Hex([]byte("hello")) {
		t.Fatalf("got X-Amz-Content-Sha256 = %q, want sha256 of hello", got)
	}
}
