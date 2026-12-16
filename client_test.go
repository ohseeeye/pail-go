package pail

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/ohseeeye/pail-go/auth"
)

func TestNewValidation(t *testing.T) {
	if _, err := New(nil); err == nil {
		t.Fatal("expected error for nil options")
	}
	if _, err := New(&Options{Endpoint: "ftp://example.com"}); err == nil {
		t.Fatal("expected error for unsupported scheme")
	}

	c, err := New(&Options{
		Endpoint:  "http://127.0.0.1:9000",
		PathStyle: true,
		Auth:      auth.NoAuth(),
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	b := c.Bucket("test-bucket")
	if b.Name() != "test-bucket" {
		t.Fatalf("got bucket name %q, want %q", b.Name(), "test-bucket")
	}
}

func TestErrorMatching(t *testing.T) {
	tests := []struct {
		name   string
		err    *Error
		target error
	}{
		{
			name:   "NoSuchKey matches ErrNotFound",
			err:    &Error{StatusCode: http.StatusNotFound, Code: "NoSuchKey"},
			target: ErrNotFound,
		},
		{
			name:   "HEAD 404 without code matches ErrNotFound",
			err:    &Error{StatusCode: http.StatusNotFound},
			target: ErrNotFound,
		},
		{
			name:   "PreconditionFailed matches ErrPreconditionFailed",
			err:    &Error{StatusCode: http.StatusPreconditionFailed, Code: "PreconditionFailed"},
			target: ErrPreconditionFailed,
		},
		{
			name:   "AccessDenied matches ErrAccessDenied",
			err:    &Error{StatusCode: http.StatusForbidden, Code: "AccessDenied"},
			target: ErrAccessDenied,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if !errors.Is(tc.err, tc.target) {
				t.Fatalf("expected %v to match %v", tc.err, tc.target)
			}
		})
	}
}

func TestBearerAuthAgainstFakeGCS(t *testing.T) {
	fake := newFakeS3()
	fake.requireAuth = "Bearer "
	client := newTestClient(t, fake, Options{
		Auth: auth.Bearer(auth.TokenFunc(func(context.Context) (string, error) {
			return "oauth2-gcp-token", nil
		})),
	})

	ctx := context.Background()
	if err := client.CreateBucket(ctx, "gcs-bucket"); err != nil {
		t.Fatal(err)
	}
	b := client.Bucket("gcs-bucket")
	if _, err := b.PutBytes(ctx, "manifest.json", []byte(`{"schemaVersion":2}`), nil); err != nil {
		t.Fatal(err)
	}
	if got := fake.lastReqHdr.Get("Authorization"); got != "Bearer oauth2-gcp-token" {
		t.Fatalf("got Authorization %q", got)
	}
}
