package pail

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/ohseeeye/pail-go/auth"
)

func TestPresignOptionsSessionTokenAndUnsupported(t *testing.T) {
	ctx := context.Background()

	// Bearer auth does not implement auth.Presigner -> ErrUnsupported.
	bearerClient, err := New(&Options{
		Endpoint: "https://storage.googleapis.com",
		Auth:     auth.Bearer(auth.TokenFunc(func(context.Context) (string, error) { return "tok", nil })),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bearerClient.Bucket("b").PresignGet(ctx, "k", time.Minute, nil); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported for Bearer presign, got %v", err)
	}

	// SigV4 with temporary session credentials embeds X-Amz-Security-Token.
	stsClient, err := New(&Options{
		Endpoint:  "http://127.0.0.1:9000",
		PathStyle: true,
		Auth:      auth.StaticSigV4("ASIAEXAMPLE", "secret", "session-token-xyz", "us-east-1"),
	})
	if err != nil {
		t.Fatal(err)
	}
	b := stsClient.Bucket("blobs")

	if _, err := b.PresignGet(ctx, "k", 0, nil); err == nil {
		t.Fatal("expected error for 0 expiry")
	}
	if _, err := b.PresignGet(ctx, "k", 8*24*time.Hour, nil); err == nil {
		t.Fatal("expected error for >7d expiry")
	}

	rawURL, err := b.PresignGet(ctx, "dir/file.bin", 15*time.Minute, &PresignOptions{
		ResponseContentType:        "application/octet-stream",
		ResponseContentDisposition: `attachment; filename="file.bin"`,
	})
	if err != nil {
		t.Fatalf("PresignGet: %v", err)
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	if q.Get("X-Amz-Security-Token") != "session-token-xyz" {
		t.Fatalf("missing X-Amz-Security-Token in %s", rawURL)
	}
	if q.Get("response-content-type") != "application/octet-stream" {
		t.Fatalf("missing response-content-type in %s", rawURL)
	}

	putURL, err := b.PresignPut(ctx, "upload.bin", 5*time.Minute, &PresignOptions{ContentType: "application/json"})
	if err != nil {
		t.Fatalf("PresignPut: %v", err)
	}
	pu, _ := url.Parse(putURL)
	if !strings.Contains(pu.Query().Get("X-Amz-SignedHeaders"), "content-type") {
		t.Fatalf("expected content-type in X-Amz-SignedHeaders, got %q", pu.Query().Get("X-Amz-SignedHeaders"))
	}
}
