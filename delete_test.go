package pail

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestDeleteManyAndFallback(t *testing.T) {
	f := newFakeS3()
	c := newTestClient(t, f, Options{})
	ctx := context.Background()
	if err := c.CreateBucket(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	b := c.Bucket("b")

	for i := range 5 {
		if _, err := b.PutBytes(ctx, fmt.Sprintf("k/%d", i), []byte("x"), nil); err != nil {
			t.Fatal(err)
		}
	}

	// Partial per-key error reported cleanly.
	f.deleteKeysErr["k/2"] = "AccessDenied"
	delErrs, err := b.DeleteMany(ctx, []string{"k/0", "k/1", "k/2"}, nil)
	if err != nil {
		t.Fatalf("DeleteMany: %v", err)
	}
	if len(delErrs) != 1 || delErrs[0].Key != "k/2" || delErrs[0].Code != "AccessDenied" {
		t.Fatalf("unexpected delErrs: %+v", delErrs)
	}
	if _, err := b.Stat(ctx, "k/0"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected k/0 deleted, got %v", err)
	}
	if _, err := b.Stat(ctx, "k/2"); err != nil {
		t.Fatalf("expected k/2 preserved: %v", err)
	}

	// FallbackSingleDelete when server returns 501 NotImplemented.
	f.disableBatchDel = true
	if _, err := b.DeleteMany(ctx, []string{"k/3", "k/4"}, nil); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported without fallback, got %v", err)
	}
	delErrs, err = b.DeleteMany(ctx, []string{"k/3", "k/4"}, &DeleteOptions{FallbackSingleDelete: true, Concurrency: 2})
	if err != nil || len(delErrs) != 0 {
		t.Fatalf("fallback DeleteMany: errs=%+v err=%v", delErrs, err)
	}
	for _, k := range []string{"k/3", "k/4"} {
		if _, err := b.Stat(ctx, k); !errors.Is(err, ErrNotFound) {
			t.Fatalf("expected %s deleted via fallback, got %v", k, err)
		}
	}
}
