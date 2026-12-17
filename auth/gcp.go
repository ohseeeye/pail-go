package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

// GCEMetadataOptions configures [GCEMetadata] for GCP Workload Identity on
// GKE, Cloud Run, and GCE.
type GCEMetadataOptions struct {
	// Endpoint overrides the metadata server base URL. Defaults to
	// GCE_METADATA_HOST or "http://metadata.google.internal".
	Endpoint string

	// ServiceAccount defaults to "default".
	ServiceAccount string

	// Scopes optionally requests specific OAuth2 scopes.
	Scopes []string

	Transport     http.RoundTripper
	Timeout       time.Duration
	RefreshBuffer time.Duration
	Now           func() time.Time
}

type tokenRefreshCall struct {
	done  chan struct{}
	token string
	err   error
}

type gceTokenSource struct {
	endpoint       string
	serviceAccount string
	scopes         []string
	client         *http.Client
	refreshBuffer  time.Duration
	now            func() time.Time

	mu       sync.RWMutex
	token    string
	expires  time.Time
	inflight *tokenRefreshCall
}

// GCEMetadata returns a cached [TokenSource] that fetches OAuth2 access tokens
// from the Google Cloud metadata server (GKE Workload Identity, Cloud Run, GCE)
// for keyless authentication to the GCS XML API via [Bearer].
func GCEMetadata(opts *GCEMetadataOptions) TokenSource {
	var o GCEMetadataOptions
	if opts != nil {
		o = *opts
	}
	endpoint := strings.TrimSuffix(o.Endpoint, "/")
	if endpoint == "" {
		if host := strings.TrimSpace(os.Getenv("GCE_METADATA_HOST")); host != "" {
			if strings.HasPrefix(host, "http://") || strings.HasPrefix(host, "https://") {
				endpoint = strings.TrimSuffix(host, "/")
			} else {
				endpoint = "http://" + strings.TrimSuffix(host, "/")
			}
		} else {
			endpoint = "http://metadata.google.internal"
		}
	}
	sa := o.ServiceAccount
	if sa == "" {
		sa = "default"
	}
	buf := o.RefreshBuffer
	if buf <= 0 {
		buf = defaultRefreshBuffer
	}
	now := o.Now
	if now == nil {
		now = time.Now
	}
	return &gceTokenSource{
		endpoint:       endpoint,
		serviceAccount: sa,
		scopes:         o.Scopes,
		client:         metadataHTTPClient(o.Transport, o.Timeout, defaultMetadataTimeout),
		refreshBuffer:  buf,
		now:            now,
	}
}

func (g *gceTokenSource) isFreshLocked() bool {
	return g.token != "" && g.now().Add(g.refreshBuffer).Before(g.expires)
}

func (g *gceTokenSource) Token(ctx context.Context) (string, error) {
	g.mu.RLock()
	if g.isFreshLocked() {
		tok := g.token
		g.mu.RUnlock()
		return tok, nil
	}
	g.mu.RUnlock()

	if err := ctx.Err(); err != nil {
		return "", err
	}

	g.mu.Lock()
	if g.isFreshLocked() {
		tok := g.token
		g.mu.Unlock()
		return tok, nil
	}

	call := g.inflight
	if call == nil {
		call = &tokenRefreshCall{done: make(chan struct{})}
		g.inflight = call
		refreshCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultRefreshTimeout)
		go func() {
			defer cancel()
			tok, expires, err := g.fetchToken(refreshCtx)
			g.mu.Lock()
			if err == nil {
				g.token = tok
				g.expires = expires
			}
			g.inflight = nil
			call.token = tok
			call.err = err
			close(call.done)
			g.mu.Unlock()
		}()
	}
	g.mu.Unlock()

	select {
	case <-call.done:
		return call.token, call.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (g *gceTokenSource) fetchToken(ctx context.Context) (string, time.Time, error) {
	now := g.now()
	u := g.endpoint + "/computeMetadata/v1/instance/service-accounts/" + url.PathEscape(g.serviceAccount) + "/token"
	if len(g.scopes) > 0 {
		u += "?scopes=" + url.QueryEscape(strings.Join(g.scopes, ","))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return "", time.Time{}, err
	}
	req.Header.Set("Metadata-Flavor", "Google")

	resp, err := g.client.Do(req)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("auth: GCE metadata token request: %w", err)
	}
	defer func() {
		drainBody(resp.Body)
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return "", time.Time{}, fmt.Errorf("auth: GCE metadata token status %d", resp.StatusCode)
	}

	var payload struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int64  `json:"expires_in"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&payload); err != nil {
		return "", time.Time{}, fmt.Errorf("auth: decode GCE metadata token: %w", err)
	}
	if payload.AccessToken == "" {
		return "", time.Time{}, errors.New("auth: GCE metadata returned empty access_token")
	}

	return payload.AccessToken, now.Add(time.Duration(payload.ExpiresIn) * time.Second), nil
}
