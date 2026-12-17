package auth

import (
	"context"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestGCEMetadata(t *testing.T) {
	var calls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/computeMetadata/v1/instance/service-accounts/default/token", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Metadata-Flavor") != "Google" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		n := calls.Add(1)
		_, _ = io.WriteString(w, `{"access_token":"gce-tok-`+string('0'+n)+`","expires_in":3600,"token_type":"Bearer"}`)
	})

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	ts := GCEMetadata(&GCEMetadataOptions{
		Endpoint:      "http://metadata.google.internal",
		Scopes:        []string{"https://www.googleapis.com/auth/devstorage.read_write"},
		Transport:     handlerTransport{h: mux},
		RefreshBuffer: 5 * time.Minute,
		Now: func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		},
	})

	tok1, err := ts.Token(context.Background())
	if err != nil || tok1 != "gce-tok-1" {
		t.Fatalf("Token 1 = %q, %v", tok1, err)
	}
	tok2, err := ts.Token(context.Background())
	if err != nil || tok2 != "gce-tok-1" || calls.Load() != 1 {
		t.Fatalf("Token 2 = %q, calls=%d, err=%v", tok2, calls.Load(), err)
	}

	mu.Lock()
	now = now.Add(56 * time.Minute)
	mu.Unlock()
	tok3, err := ts.Token(context.Background())
	if err != nil || tok3 != "gce-tok-2" || calls.Load() != 2 {
		t.Fatalf("Token 3 = %q, calls=%d, err=%v", tok3, calls.Load(), err)
	}
}

func TestGCEMetadataConcurrentRefreshAndCallerCancellation(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32

	mux := http.NewServeMux()
	mux.HandleFunc("/computeMetadata/v1/instance/service-accounts/default/token", func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(started)
		}
		select {
		case <-release:
			_, _ = io.WriteString(w, `{"access_token":"gce-fresh","expires_in":3600,"token_type":"Bearer"}`+"\n")
		case <-r.Context().Done():
			w.WriteHeader(http.StatusRequestTimeout)
		}
	})

	ts := GCEMetadata(&GCEMetadataOptions{
		Endpoint:  "http://metadata.google.internal",
		Transport: handlerTransport{h: mux},
	})

	const healthyCount = 10
	var wg sync.WaitGroup
	errCh := make(chan error, healthyCount)

	wg.Add(1)
	go func() {
		defer wg.Done()
		tok, err := ts.Token(context.Background())
		if err != nil || tok != "gce-fresh" {
			errCh <- context.DeadlineExceeded
		}
	}()
	<-started

	for range healthyCount - 1 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tok, err := ts.Token(context.Background())
			if err != nil || tok != "gce-fresh" {
				errCh <- context.DeadlineExceeded
			}
		}()
	}

	cctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := ts.Token(cctx); err != context.DeadlineExceeded {
		t.Fatalf("expected waiter timeout, got %v", err)
	}

	close(release)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("healthy caller failed: %v", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected singleflight GCE metadata fetch, got %d calls", got)
	}
}
