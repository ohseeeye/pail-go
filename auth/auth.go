package auth

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

const (
	defaultRefreshBuffer  = 5 * time.Minute
	defaultRefreshTimeout = 30 * time.Second
	maxDrainBytes         = 64 << 10
)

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

// UnsignedPayload is the SigV4 sentinel value indicating that the request body
// hash is omitted from the signature.
const UnsignedPayload = "UNSIGNED-PAYLOAD"

// EmptyPayloadSHA256 is the lowercase hex SHA-256 of an empty byte slice.
const EmptyPayloadSHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

// Authorizer authenticates an outbound S3 HTTP request.
//
// Implementations may sign the request using AWS Signature Version 4, attach
// an OAuth2 Bearer token (for example, against the Google Cloud Storage XML
// API), or leave the request unauthenticated for local development.
//
// payloadSHA256 is either the lowercase hex-encoded SHA-256 of the request
// body or [UnsignedPayload].
type Authorizer interface {
	Authorize(ctx context.Context, req *http.Request, payloadSHA256 string) error
}

// Presigner is an optional interface implemented by [Authorizer] values that
// can produce self-authenticating, time-limited URLs (for example, SigV4
// query-signed URLs or GCS V4 RSA signed URLs).
//
// Note: When presigning with temporary role credentials (SessionToken != ""),
// the resulting URL expires at the earlier of expires or the underlying
// credentials' expiration time.
type Presigner interface {
	Presign(ctx context.Context, req *http.Request, expires time.Duration) (string, error)
}

// Credentials holds AWS SigV4 access credentials.
type Credentials struct {
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	// Expires optionally records when temporary credentials expire.
	// Zero means the credentials do not expire.
	Expires time.Time
}

// CredentialsProvider supplies SigV4 credentials on demand, allowing callers
// to plug in static keys, environment variables, IMDS, IRSA, or STS refreshers
// without coupling to any cloud SDK.
type CredentialsProvider interface {
	Credentials(ctx context.Context) (Credentials, error)
}

// CredentialsFunc adapts a function to [CredentialsProvider].
type CredentialsFunc func(ctx context.Context) (Credentials, error)

// Credentials calls f(ctx).
func (f CredentialsFunc) Credentials(ctx context.Context) (Credentials, error) {
	return f(ctx)
}

// TokenSource supplies an OAuth2 / Bearer access token on demand.
// It is intentionally minimal so callers can adapt golang.org/x/oauth2 or
// custom token providers in a few lines of code.
type TokenSource interface {
	Token(ctx context.Context) (string, error)
}

// TokenFunc adapts a function to [TokenSource].
type TokenFunc func(ctx context.Context) (string, error)

// Token calls f(ctx).
func (f TokenFunc) Token(ctx context.Context) (string, error) {
	return f(ctx)
}

// CacheOptions configures [Cached].
type CacheOptions struct {
	// RefreshBuffer controls how early before Credentials.Expires the cache
	// refreshes credentials. Defaults to 5 minutes.
	RefreshBuffer time.Duration

	// Now overrides the clock (primarily for testing).
	Now func() time.Time
}

type credRefreshCall struct {
	done  chan struct{}
	creds Credentials
	err   error
}

type cachedProvider struct {
	inner         CredentialsProvider
	refreshBuffer time.Duration
	now           func() time.Time

	mu       sync.RWMutex
	cached   Credentials
	valid    bool
	inflight *credRefreshCall
}

// Cached wraps provider so credentials are reused across requests until within
// RefreshBuffer (default 5m) of Credentials.Expires.
func Cached(provider CredentialsProvider, opts *CacheOptions) CredentialsProvider {
	buf := defaultRefreshBuffer
	now := time.Now
	if opts != nil {
		if opts.RefreshBuffer > 0 {
			buf = opts.RefreshBuffer
		}
		if opts.Now != nil {
			now = opts.Now
		}
	}
	return &cachedProvider{
		inner:         provider,
		refreshBuffer: buf,
		now:           now,
	}
}

func (c *cachedProvider) isFreshLocked() bool {
	return c.valid && (c.cached.Expires.IsZero() || c.now().Add(c.refreshBuffer).Before(c.cached.Expires))
}

func (c *cachedProvider) Credentials(ctx context.Context) (Credentials, error) {
	c.mu.RLock()
	if c.isFreshLocked() {
		creds := c.cached
		c.mu.RUnlock()
		return creds, nil
	}
	c.mu.RUnlock()

	if err := ctx.Err(); err != nil {
		return Credentials{}, err
	}

	c.mu.Lock()
	if c.isFreshLocked() {
		creds := c.cached
		c.mu.Unlock()
		return creds, nil
	}
	if c.inner == nil {
		c.mu.Unlock()
		return Credentials{}, errors.New("auth: nil credentials provider")
	}

	call := c.inflight
	if call == nil {
		call = &credRefreshCall{done: make(chan struct{})}
		c.inflight = call
		refreshCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultRefreshTimeout)
		go func() {
			defer cancel()
			creds, err := c.inner.Credentials(refreshCtx)
			c.mu.Lock()
			if err == nil {
				c.cached = creds
				c.valid = true
			}
			c.inflight = nil
			call.creds = creds
			call.err = err
			close(call.done)
			c.mu.Unlock()
		}()
	}
	c.mu.Unlock()

	select {
	case <-call.done:
		return call.creds, call.err
	case <-ctx.Done():
		return Credentials{}, ctx.Err()
	}
}

// Chain tries providers in order and returns the first credentials retrieved
// without error.
func Chain(providers ...CredentialsProvider) CredentialsProvider {
	return CredentialsFunc(func(ctx context.Context) (Credentials, error) {
		var errs []error
		for _, p := range providers {
			if p == nil {
				continue
			}
			creds, err := p.Credentials(ctx)
			if err == nil {
				return creds, nil
			}
			errs = append(errs, err)
		}
		if len(errs) == 0 {
			return Credentials{}, errors.New("auth: no credential providers configured")
		}
		return Credentials{}, fmt.Errorf("auth: no credentials found in chain: %w", errors.Join(errs...))
	})
}

// BearerAuthorizer authenticates requests with an HTTP Bearer token
// (for example, OAuth2 tokens against the Google Cloud Storage XML API).
type BearerAuthorizer struct {
	source TokenSource
}

// Bearer returns an [Authorizer] that sets `Authorization: Bearer <token>`.
func Bearer(source TokenSource) *BearerAuthorizer {
	return &BearerAuthorizer{source: source}
}

// Authorize attaches a Bearer Authorization header from the token source.
func (b *BearerAuthorizer) Authorize(ctx context.Context, req *http.Request, _ string) error {
	if b.source == nil {
		return errors.New("auth: nil token source")
	}
	tok, err := b.source.Token(ctx)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	return nil
}

type noAuth struct{}

// NoAuth returns an explicit unauthenticated [Authorizer] for local development
// and testing servers (such as pail -dev).
func NoAuth() Authorizer {
	return noAuth{}
}

func (noAuth) Authorize(context.Context, *http.Request, string) error {
	return nil
}
