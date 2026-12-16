package auth

import (
	"context"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

// TestSigV4AWSOfficialVectors verifies header and presign signing against the
// official AWS S3 Signature Version 4 documentation test vectors.
func TestSigV4AWSOfficialVectors(t *testing.T) {
	fixedTime := time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC)
	auth := NewSigV4(
		CredentialsFunc(func(context.Context) (Credentials, error) {
			return Credentials{
				AccessKeyID:     "AKIAIOSFODNN7EXAMPLE",
				SecretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
			}, nil
		}),
		"us-east-1",
		&SigV4Options{Now: func() time.Time { return fixedTime }},
	)

	t.Run("GET Object with Range", func(t *testing.T) {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://examplebucket.s3.amazonaws.com/test.txt", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Range", "bytes=0-9")

		if err := auth.Authorize(context.Background(), req, EmptyPayloadSHA256); err != nil {
			t.Fatalf("Authorize failed: %v", err)
		}

		wantAuth := "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
		if got := req.Header.Get("Authorization"); got != wantAuth {
			t.Fatalf("Authorization mismatch:\n got: %s\nwant: %s", got, wantAuth)
		}
	})

	t.Run("GET Bucket List Objects with query params", func(t *testing.T) {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://examplebucket.s3.amazonaws.com/?max-keys=2&prefix=J", nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := auth.Authorize(context.Background(), req, EmptyPayloadSHA256); err != nil {
			t.Fatalf("Authorize failed: %v", err)
		}
		wantAuth := "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"
		if got := req.Header.Get("Authorization"); got != wantAuth {
			t.Fatalf("Authorization mismatch:\n got: %s\nwant: %s", got, wantAuth)
		}
	})

	t.Run("Presign GET Object 86400s", func(t *testing.T) {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://examplebucket.s3.amazonaws.com/test.txt", nil)
		if err != nil {
			t.Fatal(err)
		}
		gotURL, err := auth.Presign(context.Background(), req, 86400*time.Second)
		if err != nil {
			t.Fatalf("Presign: %v", err)
		}
		wantSig := "aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404"
		parsed, err := url.Parse(gotURL)
		if err != nil {
			t.Fatal(err)
		}
		if got := parsed.Query().Get("X-Amz-Signature"); got != wantSig {
			t.Fatalf("X-Amz-Signature:\n got: %s\nwant: %s\nURL: %s", got, wantSig, gotURL)
		}
	})

	t.Run("SessionToken included and signed", func(t *testing.T) {
		stsAuth := NewSigV4(
			CredentialsFunc(func(context.Context) (Credentials, error) {
				return Credentials{
					AccessKeyID:     "ASIAEXAMPLE",
					SecretAccessKey: "secret",
					SessionToken:    "tok-123",
				}, nil
			}),
			"us-west-2",
			&SigV4Options{Now: func() time.Time { return fixedTime }},
		)
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodHead, "https://bucket.s3.us-west-2.amazonaws.com/key", nil)
		if err := stsAuth.Authorize(context.Background(), req, EmptyPayloadSHA256); err != nil {
			t.Fatal(err)
		}
		if got := req.Header.Get("X-Amz-Security-Token"); got != "tok-123" {
			t.Fatalf("got session token %q", got)
		}
		if got := req.Header.Get("Authorization"); !strings.Contains(got, "x-amz-security-token") {
			t.Fatalf("expected x-amz-security-token in SignedHeaders, got %q", got)
		}
	})
}
