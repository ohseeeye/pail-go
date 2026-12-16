package auth

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type handlerTransport struct {
	h http.Handler
}

func (ht handlerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	r2 := req.Clone(req.Context())
	if r2.Body == nil {
		r2.Body = http.NoBody
	}
	ht.h.ServeHTTP(rec, r2)
	return rec.Result(), nil
}

func TestBearerAuthorizer(t *testing.T) {
	auth := Bearer(TokenFunc(func(context.Context) (string, error) {
		return "gcp-token-123", nil
	}))
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://storage.googleapis.com/bucket/key", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := auth.Authorize(context.Background(), req, UnsignedPayload); err != nil {
		t.Fatalf("Authorize failed: %v", err)
	}
	if got := req.Header.Get("Authorization"); got != "Bearer gcp-token-123" {
		t.Fatalf("got Authorization %q, want %q", got, "Bearer gcp-token-123")
	}
}

func TestSigV4ImplementsPresigner(t *testing.T) {
	var auth Authorizer = StaticSigV4("ak", "sk", "", "us-east-1")
	if _, ok := auth.(Presigner); !ok {
		t.Fatal("expected SigV4Authorizer to implement Presigner")
	}
}

func TestCachedRefresh(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	var calls atomic.Int32

	p := Cached(CredentialsFunc(func(context.Context) (Credentials, error) {
		n := calls.Add(1)
		mu.Lock()
		cur := now
		mu.Unlock()
		return Credentials{
			AccessKeyID:     "ak-" + string('0'+n),
			SecretAccessKey: "sk",
			SessionToken:    "st",
			Expires:         cur.Add(30 * time.Minute),
		}, nil
	}), &CacheOptions{
		RefreshBuffer: 5 * time.Minute,
		Now: func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		},
	})

	ctx := context.Background()
	c1, err := p.Credentials(ctx)
	if err != nil || c1.AccessKeyID != "ak-1" {
		t.Fatalf("first call = %+v, %v", c1, err)
	}

	mu.Lock()
	now = now.Add(20 * time.Minute)
	mu.Unlock()
	c2, err := p.Credentials(ctx)
	if err != nil || c2.AccessKeyID != "ak-1" || calls.Load() != 1 {
		t.Fatalf("cached call = %+v, calls=%d, err=%v", c2, calls.Load(), err)
	}

	mu.Lock()
	now = now.Add(6 * time.Minute)
	mu.Unlock()
	c3, err := p.Credentials(ctx)
	if err != nil || c3.AccessKeyID != "ak-2" || calls.Load() != 2 {
		t.Fatalf("refreshed call = %+v, calls=%d, err=%v", c3, calls.Load(), err)
	}
}
