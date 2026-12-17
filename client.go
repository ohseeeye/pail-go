package pail

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/ohseeeye/pail-go/auth"
	"github.com/ohseeeye/pail-go/internal/s3uri"
)

// PayloadSigning controls how outbound requests compute the SigV4 payload hash.
type PayloadSigning int

const (
	// PayloadAuto (default) hashes empty and in-memory/seekable bodies using
	// SHA-256 and uses UNSIGNED-PAYLOAD for unbuffered streaming readers.
	PayloadAuto PayloadSigning = iota

	// PayloadUnsigned sends UNSIGNED-PAYLOAD for all non-empty bodies.
	PayloadUnsigned

	// PayloadSigned always computes SHA-256 of the request body (buffering if
	// the body is not seekable).
	PayloadSigned
)

// Options configures a [Client].
type Options struct {
	// Endpoint is the base S3 HTTP(S) URL, e.g. "https://s3.us-east-1.amazonaws.com",
	// "https://storage.googleapis.com", or "http://127.0.0.1:9000". Required.
	Endpoint string

	// Auth authenticates outbound HTTP requests. If nil, [auth.NoAuth] is used.
	Auth auth.Authorizer

	// PathStyle forces path-style bucket URLs (`/{bucket}/{key}`) instead of
	// virtual-hosted-style URLs (`https://{bucket}.{host}/{key}`).
	PathStyle bool

	// Transport is the underlying HTTP RoundTripper. Defaults to a clone of
	// [http.DefaultTransport] tuned for single-host S3 concurrency
	// (MaxIdleConnsPerHost = 100).
	Transport http.RoundTripper

	// UserAgent sets the User-Agent header on outbound requests.
	UserAgent string

	// PayloadSigning controls body hashing for SigV4 signing. Defaults to [PayloadAuto].
	PayloadSigning PayloadSigning

	// MaxRetries sets the maximum number of retry attempts for transient errors
	// (429, 500, 502, 503, 504, and transient transport failures) on replayable
	// requests. Zero defaults to 3; set a negative value to disable retries.
	MaxRetries int

	// RetryBaseDelay sets the initial exponential backoff delay. Defaults to 100ms.
	RetryBaseDelay time.Duration
}

// Client talks to an S3-compatible object store endpoint.
// Use [Client.Bucket] to obtain a bucket-scoped handle for object operations.
type Client struct {
	endpoint       *url.URL
	auth           auth.Authorizer
	pathStyle      bool
	httpClient     *http.Client
	userAgent      string
	payloadSigning PayloadSigning
	maxRetries     int
	retryBaseDelay time.Duration
}

// New constructs a new [Client] from opts.
func New(opts *Options) (*Client, error) {
	if opts == nil || strings.TrimSpace(opts.Endpoint) == "" {
		return nil, errors.New("s3: endpoint is required")
	}
	u, err := url.Parse(opts.Endpoint)
	if err != nil {
		return nil, fmt.Errorf("s3: invalid endpoint %q: %w", opts.Endpoint, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("s3: endpoint %q must use http or https scheme", opts.Endpoint)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("s3: endpoint %q must include a host", opts.Endpoint)
	}

	authorizer := opts.Auth
	if authorizer == nil {
		authorizer = auth.NoAuth()
	}
	transport := opts.Transport
	if transport == nil {
		transport = defaultTransport()
	}
	ua := opts.UserAgent
	if ua == "" {
		ua = "ohseeeye/pail-go"
	}

	maxRetries := opts.MaxRetries
	if maxRetries == 0 {
		maxRetries = defaultMaxRetries
	} else if maxRetries < 0 {
		maxRetries = 0
	}
	retryBase := opts.RetryBaseDelay
	if retryBase <= 0 {
		retryBase = defaultRetryBaseDelay
	}

	return &Client{
		endpoint:       u,
		auth:           authorizer,
		pathStyle:      opts.PathStyle,
		httpClient:     &http.Client{Transport: transport},
		userAgent:      ua,
		payloadSigning: opts.PayloadSigning,
		maxRetries:     maxRetries,
		retryBaseDelay: retryBase,
	}, nil
}

// Bucket returns a lightweight handle scoped to the named bucket.
func (c *Client) Bucket(name string) *Bucket {
	return &Bucket{
		client: c,
		name:   name,
	}
}

// CloseIdleConnections closes any idle keep-alive connections held by the
// client's underlying HTTP transport.
func (c *Client) CloseIdleConnections() {
	c.httpClient.CloseIdleConnections()
}

const (
	defaultMaxIdleConnsPerHost = 100
	maxDrainBytes              = 64 << 10
)

func defaultTransport() http.RoundTripper {
	if dt, ok := http.DefaultTransport.(*http.Transport); ok {
		t := dt.Clone()
		t.MaxIdleConns = max(t.MaxIdleConns, defaultMaxIdleConnsPerHost)
		t.MaxIdleConnsPerHost = defaultMaxIdleConnsPerHost
		return t
	}
	return http.DefaultTransport
}

// drainBody discards up to maxDrainBytes from r so Go's HTTP/1.1 transport can
// return the underlying persistent connection to its idle pool on Close.
// TODO: Remove once go.mod is bumped to Go 1.27+, where net/http automatically
// drains HTTP/1 response bodies on Close (golang/go#77370).
func drainBody(r io.Reader) {
	if r == nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(r, maxDrainBytes))
}

type requestSpec struct {
	method        string
	bucket        string
	key           string
	query         url.Values
	headers       http.Header
	body          io.Reader
	contentLength int64 // < 0 means unknown
	payloadHash   string
	expectStatus  []int
}

// do builds, signs, executes, retries transient failures on replayable requests,
// and status-checks an S3 HTTP request. On success, the caller owns resp.Body.
func (c *Client) do(ctx context.Context, spec requestSpec) (*http.Response, error) {
	u, err := s3uri.BuildURL(c.endpoint, c.pathStyle, spec.bucket, spec.key, spec.query)
	if err != nil {
		return nil, err
	}

	body, contentLen, payloadHash, err := c.prepareBody(spec.body, spec.contentLength, spec.payloadHash)
	if err != nil {
		return nil, err
	}

	var (
		seeker      io.ReadSeeker
		startOffset int64
		bytesSnap   *bytes.Reader
		stringsSnap *strings.Reader
		replayable  bool
	)
	switch v := body.(type) {
	case nil:
		replayable = true
	case *bytes.Reader:
		cp := *v
		bytesSnap = &cp
		replayable = true
	case *strings.Reader:
		cp := *v
		stringsSnap = &cp
		replayable = true
	default:
		if body == http.NoBody {
			replayable = true
		} else if rs, ok := body.(io.ReadSeeker); ok {
			if off, err := rs.Seek(0, io.SeekCurrent); err == nil {
				seeker = rs
				startOffset = off
				replayable = true
			}
		}
	}

	attempts := 1
	if replayable {
		attempts += c.maxRetries
	}

	for attempt := range attempts {
		var (
			reqBody = body
			getBody func() (io.ReadCloser, error)
		)
		switch {
		case bytesSnap != nil:
			r := *bytesSnap
			reqBody = io.NopCloser(&r)
			getBody = func() (io.ReadCloser, error) {
				r := *bytesSnap
				return io.NopCloser(&r), nil
			}
		case stringsSnap != nil:
			r := *stringsSnap
			reqBody = io.NopCloser(&r)
			getBody = func() (io.ReadCloser, error) {
				r := *stringsSnap
				return io.NopCloser(&r), nil
			}
		case seeker != nil:
			if attempt > 0 {
				if _, err := seeker.Seek(startOffset, io.SeekStart); err != nil {
					return nil, fmt.Errorf("s3: rewind body for retry: %w", err)
				}
			}
			// Prevent http.Client.Do from closing caller-owned ReadSeekers (e.g. *os.File) across retries.
			reqBody = io.NopCloser(seeker)
		}

		req, err := http.NewRequestWithContext(ctx, spec.method, u.String(), reqBody)
		if err != nil {
			return nil, err
		}
		if getBody != nil {
			req.GetBody = getBody
		}
		// Preserve exact Path/RawPath built by BuildURL so net/http does not re-escape.
		req.URL = u
		req.Host = s3uri.CanonicalHost(u, "")
		if contentLen >= 0 {
			req.ContentLength = contentLen
		}
		req.Header.Set("User-Agent", c.userAgent)
		for k, vals := range spec.headers {
			for _, v := range vals {
				req.Header.Add(k, v)
			}
		}

		if err := c.auth.Authorize(ctx, req, payloadHash); err != nil {
			return nil, err
		}

		resp, err := c.httpClient.Do(req)
		if err != nil {
			if attempt+1 < attempts && isRetryableError(ctx, err) {
				if sleepErr := sleepContext(ctx, retryDelay(attempt, c.retryBaseDelay, nil)); sleepErr != nil {
					return nil, sleepErr
				}
				continue
			}
			return nil, err
		}

		if len(spec.expectStatus) == 0 || slices.Contains(spec.expectStatus, resp.StatusCode) {
			return resp, nil
		}

		if attempt+1 < attempts && isRetryableStatus(resp.StatusCode) {
			delay := retryDelay(attempt, c.retryBaseDelay, resp)
			drainBody(resp.Body)
			_ = resp.Body.Close()
			if sleepErr := sleepContext(ctx, delay); sleepErr != nil {
				return nil, sleepErr
			}
			continue
		}
		return nil, parseErrorResponse(resp, spec.method)
	}

	return nil, errors.New("s3: request failed after retries")
}

func (c *Client) prepareBody(body io.Reader, contentLen int64, precomputedHash string) (io.Reader, int64, string, error) {
	if body == nil || body == http.NoBody {
		return http.NoBody, 0, auth.EmptyPayloadSHA256, nil
	}
	if precomputedHash != "" {
		return body, contentLen, precomputedHash, nil
	}

	switch c.payloadSigning {
	case PayloadUnsigned:
		if contentLen == 0 {
			return http.NoBody, 0, auth.EmptyPayloadSHA256, nil
		}
		return body, contentLen, auth.UnsignedPayload, nil

	case PayloadSigned:
		return hashBody(body, contentLen, true)

	default: // PayloadAuto
		// Hash in-memory / seekable readers automatically; stream arbitrary readers unsigned.
		if buf, ok := body.(*bytes.Buffer); ok {
			data := buf.Bytes()
			return bytes.NewReader(data), int64(len(data)), sha256Hex(data), nil
		}
		if rs, ok := body.(io.ReadSeeker); ok {
			return hashSeekableBody(rs)
		}
		if contentLen == 0 {
			return http.NoBody, 0, auth.EmptyPayloadSHA256, nil
		}
		return body, contentLen, auth.UnsignedPayload, nil
	}
}

func hashBody(body io.Reader, contentLen int64, bufferNonSeekable bool) (io.Reader, int64, string, error) {
	if rs, ok := body.(io.ReadSeeker); ok {
		return hashSeekableBody(rs)
	}
	if !bufferNonSeekable {
		return body, contentLen, auth.UnsignedPayload, nil
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return nil, 0, "", fmt.Errorf("s3: buffer request body for signing: %w", err)
	}
	return bytes.NewReader(data), int64(len(data)), sha256Hex(data), nil
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func hashSeekableBody(rs io.ReadSeeker) (io.Reader, int64, string, error) {
	start, err := rs.Seek(0, io.SeekCurrent)
	if err != nil {
		return nil, 0, "", fmt.Errorf("s3: seek request body: %w", err)
	}
	h := sha256.New()
	n, err := io.Copy(h, rs)
	if err != nil {
		return nil, 0, "", fmt.Errorf("s3: hash request body: %w", err)
	}
	if _, err := rs.Seek(start, io.SeekStart); err != nil {
		return nil, 0, "", fmt.Errorf("s3: rewind request body: %w", err)
	}
	return rs, n, hex.EncodeToString(h.Sum(nil)), nil
}

type listBucketsResult struct {
	Buckets []struct {
		Name         string `xml:"Name"`
		CreationDate string `xml:"CreationDate"`
	} `xml:"Buckets>Bucket"`
}

// ListBuckets returns all buckets visible to the configured credentials.
func (c *Client) ListBuckets(ctx context.Context) ([]BucketInfo, error) {
	resp, err := c.do(ctx, requestSpec{
		method:       http.MethodGet,
		expectStatus: []int{http.StatusOK},
	})
	if err != nil {
		return nil, err
	}
	defer func() {
		drainBody(resp.Body)
		_ = resp.Body.Close()
	}()

	var out listBucketsResult
	if err := xml.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("s3: decode ListBuckets response: %w", err)
	}

	buckets := make([]BucketInfo, len(out.Buckets))
	for i, b := range out.Buckets {
		var created time.Time
		if b.CreationDate != "" {
			if t, err := parseS3Time(b.CreationDate); err == nil {
				created = t
			}
		}
		buckets[i] = BucketInfo{
			Name:    b.Name,
			Created: created,
		}
	}
	return buckets, nil
}

// CreateBucket creates a new bucket.
func (c *Client) CreateBucket(ctx context.Context, name string) error {
	if name == "" {
		return errors.New("s3: bucket name is required")
	}
	resp, err := c.do(ctx, requestSpec{
		method:       http.MethodPut,
		bucket:       name,
		expectStatus: []int{http.StatusOK, http.StatusNoContent},
	})
	if err != nil {
		return err
	}
	drainBody(resp.Body)
	return resp.Body.Close()
}

// HeadBucket checks whether a bucket exists and is accessible.
func (c *Client) HeadBucket(ctx context.Context, name string) error {
	if name == "" {
		return errors.New("s3: bucket name is required")
	}
	resp, err := c.do(ctx, requestSpec{
		method:       http.MethodHead,
		bucket:       name,
		expectStatus: []int{http.StatusOK},
	})
	if err != nil {
		var s3Err *Error
		if errors.As(err, &s3Err) && s3Err.StatusCode == http.StatusNotFound && s3Err.Code == "" {
			s3Err.Code = "NoSuchBucket"
		}
		return err
	}
	drainBody(resp.Body)
	return resp.Body.Close()
}

// DeleteBucket deletes an empty bucket.
func (c *Client) DeleteBucket(ctx context.Context, name string) error {
	if name == "" {
		return errors.New("s3: bucket name is required")
	}
	resp, err := c.do(ctx, requestSpec{
		method:       http.MethodDelete,
		bucket:       name,
		expectStatus: []int{http.StatusNoContent, http.StatusOK},
	})
	if err != nil {
		return err
	}
	drainBody(resp.Body)
	return resp.Body.Close()
}

// Bucket provides ergonomic object operations scoped to a single S3 bucket.
type Bucket struct {
	client            *Client
	name              string
	minPartSize       int   // internal override for unit tests; 0 => MinPartSize
	maxSingleCopySize int64 // internal override for unit tests; 0 => MaxSingleCopySize
}

// Name returns the bucket name.
func (b *Bucket) Name() string {
	return b.name
}

func parseS3TimeOrZero(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	t, _ := parseS3Time(s)
	return t
}

func parseS3Time(s string) (time.Time, error) {
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, http.TimeFormat} {
		if t, err := time.Parse(layout, s); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("unrecognized S3 timestamp %q", s)
}
