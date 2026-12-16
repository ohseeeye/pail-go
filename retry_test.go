package pail

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ohseeeye/pail-go/auth"
)

func TestRetryPolicy(t *testing.T) {
	var attempts atomic.Int32
	var lastBody string
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		lastBody = string(data)
		n := attempts.Add(1)
		if n <= 2 {
			writeXML(w, http.StatusServiceUnavailable, `<Error><Code>SlowDown</Code><Message>slow down</Message></Error>`)
			return
		}
		w.Header().Set("ETag", `"ok-etag"`)
		w.WriteHeader(http.StatusOK)
	})

	client, err := New(&Options{
		Endpoint:       "http://s3.local:9000",
		PathStyle:      true,
		Auth:           auth.StaticSigV4("ak", "sk", "", "us-east-1"),
		Transport:      handlerTransport{h: h},
		MaxRetries:     3,
		RetryBaseDelay: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	info, err := client.Bucket("b").PutBytes(context.Background(), "retry.bin", []byte("important-data"), nil)
	if err != nil {
		t.Fatalf("PutBytes with retries: %v", err)
	}
	if info.ETag != `"ok-etag"` || attempts.Load() != 3 || lastBody != "important-data" {
		t.Fatalf("unexpected retry outcome: info=%+v attempts=%d body=%q", info, attempts.Load(), lastBody)
	}

	// Caller-owned *os.File is rewound across retries without being closed.
	tmp := filepath.Join(t.TempDir(), "upload.bin")
	if err := os.WriteFile(tmp, []byte("file-payload"), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(tmp)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	attempts.Store(0)
	if _, err := client.Bucket("b").Put(context.Background(), "file.bin", f, &PutOptions{Size: int64(len("file-payload"))}); err != nil {
		t.Fatalf("Put *os.File with retries: %v", err)
	}
	if attempts.Load() != 3 || lastBody != "file-payload" {
		t.Fatalf("file retry outcome: attempts=%d body=%q", attempts.Load(), lastBody)
	}

	// 404 is NOT retried.
	attempts.Store(0)
	notFound := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		writeXML(w, http.StatusNotFound, `<Error><Code>NoSuchKey</Code><Message>missing</Message></Error>`)
	})
	c404, _ := New(&Options{
		Endpoint:       "http://s3.local:9000",
		PathStyle:      true,
		Transport:      handlerTransport{h: notFound},
		MaxRetries:     3,
		RetryBaseDelay: time.Millisecond,
	})
	if _, err := c404.Bucket("b").Get(context.Background(), "missing", nil); !errors.Is(err, ErrNotFound) || attempts.Load() != 1 {
		t.Fatalf("404 should not retry: err=%v attempts=%d", err, attempts.Load())
	}

	// Non-seekable stream with known size is NOT retried after first attempt.
	attempts.Store(0)
	if _, err := client.Bucket("b").Put(context.Background(), "nonseek.bin", io.NopCloser(bytes.NewReader([]byte("abc"))), &PutOptions{Size: 3}); err == nil || attempts.Load() != 1 {
		t.Fatalf("non-seekable stream should not retry: err=%v attempts=%d", err, attempts.Load())
	}
}
