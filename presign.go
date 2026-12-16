package pail

import (
	"context"
	"net/http"
	"net/url"
	"time"

	"github.com/ohseeeye/pail-go/auth"
	"github.com/ohseeeye/pail-go/internal/s3uri"
)

// PresignGet generates a time-limited URL for downloading key.
// Requires the configured [auth.Authorizer] to implement [auth.Presigner].
func (b *Bucket) PresignGet(ctx context.Context, key string, expires time.Duration, opts *PresignOptions) (string, error) {
	if err := b.validateKey(key); err != nil {
		return "", err
	}
	q := make(url.Values)
	if opts != nil {
		if opts.ResponseContentType != "" {
			q.Set("response-content-type", opts.ResponseContentType)
		}
		if opts.ResponseContentDisposition != "" {
			q.Set("response-content-disposition", opts.ResponseContentDisposition)
		}
	}
	return b.presign(ctx, http.MethodGet, key, q, nil, expires)
}

// PresignHead generates a time-limited URL for HEAD requests on key.
// Requires the configured [auth.Authorizer] to implement [auth.Presigner].
func (b *Bucket) PresignHead(ctx context.Context, key string, expires time.Duration, _ *PresignOptions) (string, error) {
	if err := b.validateKey(key); err != nil {
		return "", err
	}
	return b.presign(ctx, http.MethodHead, key, nil, nil, expires)
}

// PresignPut generates a time-limited URL for uploading directly to key.
// Requires the configured [auth.Authorizer] to implement [auth.Presigner].
func (b *Bucket) PresignPut(ctx context.Context, key string, expires time.Duration, opts *PresignOptions) (string, error) {
	if err := b.validateKey(key); err != nil {
		return "", err
	}
	var headers http.Header
	if opts != nil && opts.ContentType != "" {
		headers = http.Header{"Content-Type": {opts.ContentType}}
	}
	return b.presign(ctx, http.MethodPut, key, nil, headers, expires)
}

func (b *Bucket) presign(ctx context.Context, method, key string, query url.Values, headers http.Header, expires time.Duration) (string, error) {
	p, ok := b.client.auth.(auth.Presigner)
	if !ok {
		return "", ErrUnsupported
	}
	u, err := s3uri.BuildURL(b.client.endpoint, b.client.pathStyle, b.name, key, query)
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), nil)
	if err != nil {
		return "", err
	}
	req.URL = u
	req.Host = s3uri.CanonicalHost(u, "")
	for k, vals := range headers {
		for _, v := range vals {
			req.Header.Add(k, v)
		}
	}
	return p.Presign(ctx, req, expires)
}
