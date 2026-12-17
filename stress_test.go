package pail

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ohseeeye/pail-go/auth"
)

func TestDefaultTransportPooling(t *testing.T) {
	c, err := New(&Options{
		Endpoint:  "http://127.0.0.1:9000",
		PathStyle: true,
		Auth:      auth.NoAuth(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseIdleConnections()

	tr, ok := c.httpClient.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("expected *http.Transport, got %T", c.httpClient.Transport)
	}
	if tr == http.DefaultTransport {
		t.Fatal("default client transport must be a clone, not http.DefaultTransport")
	}
	if tr.MaxIdleConnsPerHost < defaultMaxIdleConnsPerHost {
		t.Fatalf("MaxIdleConnsPerHost = %d, want >= %d", tr.MaxIdleConnsPerHost, defaultMaxIdleConnsPerHost)
	}
	if tr.MaxIdleConns < defaultMaxIdleConnsPerHost {
		t.Fatalf("MaxIdleConns = %d, want >= %d", tr.MaxIdleConns, defaultMaxIdleConnsPerHost)
	}
}

// pipeListener is an in-memory net.Listener backed by net.Pipe so real
// net/http.Transport keep-alive pooling and HTTP/1.1 body draining can be
// tested without opening OS sockets.
type pipeListener struct {
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
	dials  atomic.Int32
}

func newPipeListener() *pipeListener {
	return &pipeListener{
		conns:  make(chan net.Conn, 64),
		closed: make(chan struct{}),
	}
}

func (l *pipeListener) DialContext(ctx context.Context, _, _ string) (net.Conn, error) {
	l.dials.Add(1)
	clientConn, serverConn := net.Pipe()
	select {
	case l.conns <- serverConn:
		return clientConn, nil
	case <-l.closed:
		_ = clientConn.Close()
		_ = serverConn.Close()
		return nil, net.ErrClosed
	case <-ctx.Done():
		_ = clientConn.Close()
		_ = serverConn.Close()
		return nil, ctx.Err()
	}
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *pipeListener) Addr() net.Addr {
	return pipeAddr{}
}

type pipeAddr struct{}

func (pipeAddr) Network() string { return "pipe" }
func (pipeAddr) String() string  { return "pipe" }

func TestHTTPConnectionReuseUnderConcurrency(t *testing.T) {
	var uploadID atomic.Int64

	// Handler intentionally writes trailing newlines after XML and non-empty
	// bodies on PUT/DELETE to verify response bodies are drained for keep-alive reuse.
	mux := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodPost && q.Has("uploads"):
			id := fmt.Sprintf("up-%d", uploadID.Add(1))
			w.Header().Set("Content-Type", "application/xml")
			_, _ = fmt.Fprintf(w, "<InitiateMultipartUploadResult><UploadId>%s</UploadId></InitiateMultipartUploadResult>\n\n", id)
		case r.Method == http.MethodPut && q.Has("uploadId"):
			w.Header().Set("ETag", fmt.Sprintf(`"etag-part-%s"`, q.Get("partNumber")))
			_, _ = io.WriteString(w, "ok\n")
		case r.Method == http.MethodPost && q.Has("uploadId"):
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, "<CompleteMultipartUploadResult><ETag>\"mp-etag\"</ETag></CompleteMultipartUploadResult>\n\n")
		case r.Method == http.MethodPut:
			w.Header().Set("ETag", `"put-etag"`)
			_, _ = io.WriteString(w, "ok\n")
		case r.Method == http.MethodGet && q.Get("list-type") == "2":
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>a</Key><Size>1</Size><ETag>\"e\"</ETag></Contents></ListBucketResult>\n\n")
		case r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "deleted\n")
		default:
			w.WriteHeader(http.StatusOK)
		}
	})

	ln := newPipeListener()
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	defer func() { _ = srv.Close() }()

	tr, ok := defaultTransport().(*http.Transport)
	if !ok {
		t.Fatalf("expected *http.Transport, got %T", defaultTransport())
	}
	tr.DialContext = ln.DialContext

	c, err := New(&Options{
		Endpoint:  "http://s3.local:9000",
		PathStyle: true,
		Auth:      auth.StaticSigV4("ak", "sk", "", "us-east-1"),
		Transport: tr,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseIdleConnections()

	const (
		workers = 8
		rounds  = 15
	)
	b := c.Bucket("reuse")
	b.minPartSize = 1024
	ctx := context.Background()

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for g := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			payload := bytes.Repeat([]byte("x"), 2500) // triggers 3-part multipart upload
			for i := range rounds {
				key := fmt.Sprintf("w%d/k%d", id, i)
				if _, err := b.PutBytes(ctx, key, []byte("small"), nil); err != nil {
					errCh <- fmt.Errorf("PutBytes: %w", err)
					return
				}
				w, err := b.OpenWriter(ctx, key+"-mp", &WriterOptions{PartSize: 1024, Concurrency: 2})
				if err != nil {
					errCh <- fmt.Errorf("OpenWriter: %w", err)
					return
				}
				if _, err := w.Write(payload); err != nil {
					_ = w.Cancel()
					errCh <- fmt.Errorf("Write: %w", err)
					return
				}
				if _, err := w.Commit(); err != nil {
					_ = w.Cancel()
					errCh <- fmt.Errorf("Commit: %w", err)
					return
				}
				for _, err := range b.List(ctx, &ListOptions{Limit: 1}) {
					if err != nil {
						errCh <- fmt.Errorf("List: %w", err)
						return
					}
				}
				if err := b.Delete(ctx, key); err != nil {
					errCh <- fmt.Errorf("Delete: %w", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// 8 workers * 15 rounds * 8 requests/round = 960 HTTP requests total.
	// With MaxIdleConnsPerHost=100 and body draining, connections should stay near worker concurrency.
	if dials := ln.dials.Load(); dials > workers*3 {
		t.Fatalf("expected connection reuse across 960 requests, got %d new connections (want <= %d)", dials, workers*3)
	}
}

func TestObjectWriterSmallFastPathNoOverAllocation(t *testing.T) {
	f := newFakeS3()
	c := newTestClient(t, f, Options{})
	ctx := context.Background()
	if err := c.CreateBucket(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	b := c.Bucket("b")

	w, err := b.OpenWriter(ctx, "tiny.json", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Cancel() }()

	if _, err := w.Write([]byte(`{"small":"manifest"}`)); err != nil {
		t.Fatal(err)
	}
	ow, ok := w.(*objectWriter)
	if !ok {
		t.Fatalf("unexpected writer type %T", w)
	}
	if cap(ow.buf) > 64<<10 {
		t.Fatalf("small fast-path write over-allocated buffer: cap=%d (want <= 64 KiB, not DefaultPartSize=%d)", cap(ow.buf), DefaultPartSize)
	}
	if _, err := w.Commit(); err != nil {
		t.Fatal(err)
	}
	if ow.buf != nil {
		t.Fatal("expected writer buffer to be released after Commit")
	}
}

type repeatingReader struct {
	remaining int64
	chunk     []byte
}

func (r *repeatingReader) Read(p []byte) (int, error) {
	if r.remaining <= 0 {
		return 0, io.EOF
	}
	n := len(p)
	if int64(n) > r.remaining {
		n = int(r.remaining)
	}
	copied := 0
	for copied < n {
		k := copy(p[copied:n], r.chunk)
		copied += k
	}
	r.remaining -= int64(n)
	return n, nil
}

func TestObjectWriterBufferReuseBoundsAllocations(t *testing.T) {
	var partsReceived atomic.Int32
	discardHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodPost && q.Has("uploads"):
			_, _ = io.WriteString(w, `<InitiateMultipartUploadResult><UploadId>u1</UploadId></InitiateMultipartUploadResult>`)
		case r.Method == http.MethodPut && q.Has("uploadId"):
			partsReceived.Add(1)
			w.Header().Set("ETag", fmt.Sprintf(`"p-%s"`, q.Get("partNumber")))
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && q.Has("uploadId"):
			_, _ = io.WriteString(w, `<CompleteMultipartUploadResult><ETag>"done"</ETag></CompleteMultipartUploadResult>`)
		default:
			w.WriteHeader(http.StatusOK)
		}
	})

	c, err := New(&Options{
		Endpoint:       "http://s3.local:9000",
		PathStyle:      true,
		Auth:           auth.NoAuth(),
		Transport:      handlerTransport{h: discardHandler},
		PayloadSigning: PayloadUnsigned,
	})
	if err != nil {
		t.Fatal(err)
	}
	b := c.Bucket("stream")
	const partSize = 512 << 10 // 512 KiB
	b.minPartSize = partSize

	const totalParts = 40
	const totalBytes = int64(totalParts * partSize) // 20 MiB

	for _, concurrency := range []int{1, 4} {
		t.Run(fmt.Sprintf("concurrency=%d", concurrency), func(t *testing.T) {
			partsReceived.Store(0)
			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)

			w, err := b.OpenWriter(context.Background(), "big.bin", &WriterOptions{
				PartSize:       partSize,
				Concurrency:    concurrency,
				ForceMultipart: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			src := &repeatingReader{
				remaining: totalBytes,
				chunk:     bytes.Repeat([]byte("A"), 32<<10),
			}
			if _, err := io.Copy(w, src); err != nil {
				_ = w.Cancel()
				t.Fatal(err)
			}
			info, err := w.Commit()
			if err != nil {
				t.Fatal(err)
			}
			if info.Size != totalBytes || partsReceived.Load() != totalParts {
				t.Fatalf("size=%d parts=%d", info.Size, partsReceived.Load())
			}

			runtime.ReadMemStats(&after)
			allocDelta := after.TotalAlloc - before.TotalAlloc
			// Without buffer pooling, 40 parts * 512 KiB = 20 MiB+ just for part buffers.
			// With pooling, at most (concurrency+1) buffers (~2.5 MiB for c=4, ~512 KiB for c=1)
			// plus modest per-request metadata should be allocated.
			maxExpected := uint64((concurrency + 4) * partSize)
			if allocDelta > maxExpected {
				t.Fatalf("allocated %d bytes for %d-byte upload (want <= %d bytes with buffer reuse)", allocDelta, totalBytes, maxExpected)
			}
		})
	}
}

func TestStressConcurrentFaultsAndNoGoroutineLeaks(t *testing.T) {
	f := newFakeS3()
	var partAttempts sync.Map
	faulty := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Inject a deterministic transient 503 on the first attempt of every odd
		// UploadPart/UploadPartCopy, and a hard 400 on part 3 of "hardfail" keys.
		if r.Method == http.MethodPut && r.URL.Query().Has("uploadId") {
			partStr := r.URL.Query().Get("partNumber")
			if strings.Contains(r.URL.Path, "hardfail") && partStr == "3" {
				writeXML(w, http.StatusBadRequest, `<Error><Code>InvalidPart</Code><Message>injected hard failure</Message></Error>`)
				return
			}
			if partNum, err := strconv.Atoi(partStr); err == nil && partNum%2 == 1 {
				attemptKey := r.URL.Query().Get("uploadId") + ":" + partStr
				if _, seen := partAttempts.LoadOrStore(attemptKey, true); !seen {
					writeXML(w, http.StatusServiceUnavailable, `<Error><Code>SlowDown</Code><Message>transient</Message></Error>`)
					return
				}
			}
		}
		f.ServeHTTP(w, r)
	})

	c, err := New(&Options{
		Endpoint:       "http://s3.local:9000",
		PathStyle:      true,
		Auth:           auth.StaticSigV4("ak", "sk", "", "us-east-1"),
		Transport:      handlerTransport{h: faulty},
		MaxRetries:     3,
		RetryBaseDelay: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := c.CreateBucket(ctx, "stress"); err != nil {
		t.Fatal(err)
	}
	b := c.Bucket("stress")
	b.minPartSize = 1024

	// Seed source objects for concurrent Compose.
	for i := range 6 {
		if _, err := b.PutBytes(ctx, fmt.Sprintf("src-%d", i), bytes.Repeat([]byte(strconv.Itoa(i)), 1024), nil); err != nil {
			t.Fatal(err)
		}
	}

	runtime.GC()
	baselineGoroutines := runtime.NumGoroutine()

	var wg sync.WaitGroup
	errCh := make(chan error, 64)

	// 1. Concurrent multipart uploads experiencing transient 503 retries.
	for g := range 6 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			payload := bytes.Repeat([]byte{byte('a' + id)}, 6*1024+123)
			for round := range 4 {
				w, err := b.OpenWriter(ctx, fmt.Sprintf("ok-%d-%d", id, round), &WriterOptions{
					PartSize:    1024,
					Concurrency: 4,
				})
				if err != nil {
					errCh <- err
					return
				}
				if _, err := w.Write(payload); err != nil {
					_ = w.Cancel()
					errCh <- err
					return
				}
				if _, err := w.Commit(); err != nil {
					_ = w.Cancel()
					errCh <- err
					return
				}
			}
		}(g)
	}

	// 2. Concurrent uploads that hit non-retryable failures and must Cancel cleanly.
	for g := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			w, err := b.OpenWriter(ctx, fmt.Sprintf("hardfail-%d", id), &WriterOptions{
				PartSize:    1024,
				Concurrency: 4,
			})
			if err != nil {
				errCh <- err
				return
			}
			_, writeErr := w.Write(bytes.Repeat([]byte("Z"), 8*1024))
			_, commitErr := w.Commit()
			if writeErr == nil && commitErr == nil {
				errCh <- errors.New("expected hardfail upload to fail")
			}
			if err := w.Cancel(); err != nil {
				errCh <- fmt.Errorf("Cancel after hardfail: %w", err)
			}
		}(g)
	}

	// 3. Concurrent context-canceled uploads.
	for g := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			cctx, cancel := context.WithCancel(ctx)
			w, err := b.OpenWriter(cctx, fmt.Sprintf("canceled-%d", id), &WriterOptions{
				PartSize:       1024,
				Concurrency:    4,
				ForceMultipart: true,
			})
			if err != nil {
				cancel()
				errCh <- err
				return
			}
			_, _ = w.Write(bytes.Repeat([]byte("C"), 2*1024))
			cancel()
			_, _ = w.Write(bytes.Repeat([]byte("C"), 2*1024))
			if err := w.Cancel(); err != nil {
				errCh <- fmt.Errorf("Cancel after ctx cancel: %w", err)
			}
		}(g)
	}

	// 4. Concurrent Compose (both succeeding and failing on missing source).
	for g := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			sources := []ComposeSource{
				{Key: "src-0"}, {Key: "src-1"}, {Key: "src-2"}, {Key: "src-3"},
			}
			if id%2 == 1 {
				sources = append(sources, ComposeSource{Key: "missing-source"})
			}
			_, err := b.Compose(ctx, fmt.Sprintf("composed-%d", id), sources, &ComposeOptions{Concurrency: 3})
			if id%2 == 0 && err != nil {
				errCh <- fmt.Errorf("Compose ok: %w", err)
			}
			if id%2 == 1 && !errors.Is(err, ErrNotFound) {
				errCh <- fmt.Errorf("Compose missing expected ErrNotFound, got %v", err)
			}
		}(g)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Verify no orphaned multipart uploads remain.
	for u, err := range b.ListUploads(ctx, nil) {
		t.Fatalf("unexpected orphaned multipart upload: %+v (err=%v)", u, err)
	}

	// Verify goroutine count returns to baseline.
	deadline := time.Now().Add(2 * time.Second)
	for {
		runtime.GC()
		if cur := runtime.NumGoroutine(); cur <= baselineGoroutines+2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine leak detected: baseline=%d current=%d", baselineGoroutines, runtime.NumGoroutine())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestReplayableBodySetsGetBody(t *testing.T) {
	var seenGetBody atomic.Int32
	tr := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.GetBody != nil {
			seenGetBody.Add(1)
			rc1, err := req.GetBody()
			if err != nil {
				return nil, err
			}
			b1, _ := io.ReadAll(rc1)
			_ = rc1.Close()

			rc2, err := req.GetBody()
			if err != nil {
				return nil, err
			}
			b2, _ := io.ReadAll(rc2)
			_ = rc2.Close()

			if !bytes.Equal(b1, b2) || len(b1) == 0 {
				return nil, fmt.Errorf("GetBody returned mismatched snapshots: %q vs %q", b1, b2)
			}
		}
		_, _ = io.Copy(io.Discard, req.Body)
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"ETag": {`"ok"`}},
			Body:       http.NoBody,
		}, nil
	})

	c, err := New(&Options{
		Endpoint:  "http://s3.local:9000",
		PathStyle: true,
		Auth:      auth.NoAuth(),
		Transport: tr,
	})
	if err != nil {
		t.Fatal(err)
	}
	b := c.Bucket("b")
	if _, err := b.PutBytes(context.Background(), "bytes", []byte("hello-bytes"), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Put(context.Background(), "str", strings.NewReader("hello-str"), nil); err != nil {
		t.Fatal(err)
	}
	if seenGetBody.Load() != 2 {
		t.Fatalf("expected GetBody to be set on both requests, got %d", seenGetBody.Load())
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestSharedPartBufPoolExactAndBounded(t *testing.T) {
	t.Cleanup(func() {
		sharedPartPoolsMu.Lock()
		clear(sharedPartPools)
		sharedPartPoolsMu.Unlock()
	})

	// Below MinPartSize or above maxPooledPartSize are not placed in the shared pool.
	if p := sharedPartBufPool(MinPartSize - 1); p != nil {
		t.Fatalf("expected nil pool below MinPartSize, got %v", p)
	}
	if p := sharedPartBufPool(maxPooledPartSize + 1); p != nil {
		t.Fatalf("expected nil pool above maxPooledPartSize, got %v", p)
	}

	// Arbitrary valid sizes (5 MiB, decimal 10 MB, 8 MiB) get exact-capacity pools.
	for _, sz := range []int{MinPartSize, DefaultPartSize, 10_000_000} {
		p := sharedPartBufPool(sz)
		if p == nil {
			t.Fatalf("expected shared pool for size %d", sz)
		}
		bp, ok := p.Get().(*[]byte)
		if !ok || cap(*bp) != sz || len(*bp) != 0 {
			t.Fatalf("pool(%d) returned cap=%d len=%d", sz, cap(*bp), len(*bp))
		}
		p.Put(bp)
	}

	// Verify pool map cardinality stays bounded by maxSharedPartPools.
	for i := range maxSharedPartPools + 5 {
		_ = sharedPartBufPool(MinPartSize + i*1024)
	}
	sharedPartPoolsMu.RLock()
	n := len(sharedPartPools)
	sharedPartPoolsMu.RUnlock()
	if n > maxSharedPartPools {
		t.Fatalf("sharedPartPools grew to %d (want <= %d)", n, maxSharedPartPools)
	}
}
