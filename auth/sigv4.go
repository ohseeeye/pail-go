package auth

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ohseeeye/pail-go/internal/s3uri"
)

const (
	sigV4Algorithm      = "AWS4-HMAC-SHA256"
	sigV4TimeFmt        = "20060102T150405Z"
	maxSigV4PresignSecs = 7 * 24 * 60 * 60 // 7 days per AWS SigV4 specification
)

// SigV4Options configures an AWS Signature Version 4 [Authorizer].
type SigV4Options struct {
	// Service defaults to "s3".
	Service string

	// Now overrides the clock used for signing timestamps (primarily for testing).
	Now func() time.Time
}

type cachedSigningKey struct {
	secret    string
	shortDate string
	key       [sha256.Size]byte
}

// SigV4Authorizer signs requests and presigned URLs using AWS Signature Version 4.
type SigV4Authorizer struct {
	provider CredentialsProvider
	region   string
	service  string
	now      func() time.Time
	keyCache atomic.Pointer[cachedSigningKey]
}

// NewSigV4 returns an [Authorizer] (and [Presigner]) that signs requests using
// AWS Signature Version 4 with credentials retrieved from provider.
func NewSigV4(provider CredentialsProvider, region string, opts *SigV4Options) *SigV4Authorizer {
	service := "s3"
	now := time.Now
	if opts != nil {
		if opts.Service != "" {
			service = opts.Service
		}
		if opts.Now != nil {
			now = opts.Now
		}
	}
	if region == "" {
		region = "us-east-1"
	}
	return &SigV4Authorizer{
		provider: provider,
		region:   region,
		service:  service,
		now:      now,
	}
}

// StaticSigV4 is a convenience constructor for [NewSigV4] with static credentials.
func StaticSigV4(accessKeyID, secretAccessKey, sessionToken, region string) *SigV4Authorizer {
	creds := Credentials{
		AccessKeyID:     accessKeyID,
		SecretAccessKey: secretAccessKey,
		SessionToken:    sessionToken,
	}
	return NewSigV4(CredentialsFunc(func(context.Context) (Credentials, error) {
		return creds, nil
	}), region, nil)
}

// Authorize signs req using AWS Signature Version 4.
func (a *SigV4Authorizer) Authorize(ctx context.Context, req *http.Request, payloadSHA256 string) error {
	if a.provider == nil {
		return errors.New("auth: nil credentials provider")
	}
	creds, err := a.provider.Credentials(ctx)
	if err != nil {
		return fmt.Errorf("auth: retrieve credentials: %w", err)
	}
	if creds.AccessKeyID == "" || creds.SecretAccessKey == "" {
		return errors.New("auth: empty access key or secret key")
	}
	if payloadSHA256 == "" {
		payloadSHA256 = EmptyPayloadSHA256
	}

	now := a.now().UTC()
	amzDate := now.Format(sigV4TimeFmt)
	shortDate := amzDate[:8]

	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadSHA256)
	if creds.SessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", creds.SessionToken)
	}

	host := s3uri.CanonicalHost(req.URL, req.Host)
	canonicalURI := s3uri.CanonicalRequestURI(req.URL, a.service)
	canonicalQuery, err := canonicalQueryString(req.URL.RawQuery)
	if err != nil {
		return fmt.Errorf("auth: canonicalize query: %w", err)
	}
	canonicalHeaders, signedHeaders := buildCanonicalHeaders(req.Header, host)

	canonicalRequest := strings.Join([]string{
		req.Method,
		canonicalURI,
		canonicalQuery,
		canonicalHeaders,
		signedHeaders,
		payloadSHA256,
	}, "\n")

	scope := shortDate + "/" + a.region + "/" + a.service + "/aws4_request"
	stringToSign := strings.Join([]string{
		sigV4Algorithm,
		amzDate,
		scope,
		sha256Hex([]byte(canonicalRequest)),
	}, "\n")

	signingKey := a.signingKey(creds.SecretAccessKey, shortDate)
	signature := hex.EncodeToString(hmacSHA256(signingKey, stringToSign))

	authHeader := fmt.Sprintf("%s Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		sigV4Algorithm, creds.AccessKeyID, scope, signedHeaders, signature)
	req.Header.Set("Authorization", authHeader)
	return nil
}

// Presign returns a query-signed SigV4 URL valid for expires (1 second to 7 days).
//
// When temporary role credentials are used (SessionToken != ""), X-Amz-Security-Token
// is included in the query parameters and signed. The resulting URL becomes invalid
// when either expires elapses or the underlying session token expires, whichever
// comes first.
func (a *SigV4Authorizer) Presign(ctx context.Context, req *http.Request, expires time.Duration) (string, error) {
	if a.provider == nil {
		return "", errors.New("auth: nil credentials provider")
	}
	secs := int64(expires / time.Second)
	if secs < 1 || secs > maxSigV4PresignSecs {
		return "", fmt.Errorf("auth: presign duration %v must be between 1s and 7d", expires)
	}

	creds, err := a.provider.Credentials(ctx)
	if err != nil {
		return "", fmt.Errorf("auth: retrieve credentials: %w", err)
	}
	if creds.AccessKeyID == "" || creds.SecretAccessKey == "" {
		return "", errors.New("auth: empty access key or secret key")
	}

	now := a.now().UTC()
	amzDate := now.Format(sigV4TimeFmt)
	shortDate := amzDate[:8]
	scope := shortDate + "/" + a.region + "/" + a.service + "/aws4_request"

	host := s3uri.CanonicalHost(req.URL, req.Host)
	canonicalHeaders, signedHeaders := buildCanonicalHeaders(req.Header, host)

	q, err := url.ParseQuery(req.URL.RawQuery)
	if err != nil {
		return "", fmt.Errorf("auth: parse query for presign: %w", err)
	}
	q.Set("X-Amz-Algorithm", sigV4Algorithm)
	q.Set("X-Amz-Credential", creds.AccessKeyID+"/"+scope)
	q.Set("X-Amz-Date", amzDate)
	q.Set("X-Amz-Expires", strconv.FormatInt(secs, 10))
	q.Set("X-Amz-SignedHeaders", signedHeaders)
	if creds.SessionToken != "" {
		q.Set("X-Amz-Security-Token", creds.SessionToken)
	}

	canonicalURI := s3uri.CanonicalRequestURI(req.URL, a.service)
	canonicalQuery := s3uri.EncodeQuery(q)

	canonicalRequest := strings.Join([]string{
		req.Method,
		canonicalURI,
		canonicalQuery,
		canonicalHeaders,
		signedHeaders,
		UnsignedPayload,
	}, "\n")

	stringToSign := strings.Join([]string{
		sigV4Algorithm,
		amzDate,
		scope,
		sha256Hex([]byte(canonicalRequest)),
	}, "\n")

	signingKey := a.signingKey(creds.SecretAccessKey, shortDate)
	signature := hex.EncodeToString(hmacSHA256(signingKey, stringToSign))

	u := *req.URL
	u.RawQuery = canonicalQuery + "&X-Amz-Signature=" + signature
	return u.String(), nil
}

func canonicalQueryString(rawQuery string) (string, error) {
	if rawQuery == "" {
		return "", nil
	}
	q, err := url.ParseQuery(rawQuery)
	if err != nil {
		return "", err
	}
	return s3uri.EncodeQuery(q), nil
}

func buildCanonicalHeaders(h http.Header, host string) (canonicalHeaders, signedHeaders string) {
	collected := make(map[string][]string, len(h)+1)
	collected["host"] = []string{host}

	for name, values := range h {
		lower := strings.ToLower(name)
		if !shouldSignHeader(lower) {
			continue
		}
		collected[lower] = append(collected[lower], values...)
	}

	names := make([]string, 0, len(collected))
	for name := range collected {
		names = append(names, name)
	}
	sort.Strings(names)

	var b strings.Builder
	for _, name := range names {
		vals := collected[name]
		clean := make([]string, len(vals))
		for i, v := range vals {
			clean[i] = collapseSpaces(v)
		}
		b.WriteString(name)
		b.WriteByte(':')
		b.WriteString(strings.Join(clean, ","))
		b.WriteByte('\n')
	}
	return b.String(), strings.Join(names, ";")
}

func shouldSignHeader(lower string) bool {
	if strings.HasPrefix(lower, "x-amz-") {
		return lower != "x-amz-user-agent"
	}
	switch lower {
	case "content-md5", "content-type", "range", "if-match", "if-none-match":
		return true
	default:
		return false
	}
}

func (a *SigV4Authorizer) signingKey(secret, shortDate string) []byte {
	if k := a.keyCache.Load(); k != nil && k.shortDate == shortDate && k.secret == secret {
		return k.key[:]
	}
	derived := deriveSigningKey(secret, shortDate, a.region, a.service)
	entry := &cachedSigningKey{
		secret:    secret,
		shortDate: shortDate,
	}
	copy(entry.key[:], derived)
	a.keyCache.Store(entry)
	return entry.key[:]
}

func collapseSpaces(s string) string {
	if s == "" {
		return ""
	}
	prevSpace := true // rejects leading spaces
	for i := range len(s) {
		c := s[i]
		if c == ' ' {
			if prevSpace {
				return strings.Join(strings.Fields(s), " ")
			}
			prevSpace = true
		} else if c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f' || c >= 0x80 {
			return strings.Join(strings.Fields(s), " ")
		} else {
			prevSpace = false
		}
	}
	if prevSpace { // trailing space
		return strings.Join(strings.Fields(s), " ")
	}
	return s
}

func deriveSigningKey(secret, shortDate, region, service string) []byte {
	kDate := hmacSHA256([]byte("AWS4"+secret), shortDate)
	kRegion := hmacSHA256(kDate, region)
	kService := hmacSHA256(kRegion, service)
	return hmacSHA256(kService, "aws4_request")
}

func hmacSHA256(key []byte, data string) []byte {
	m := hmac.New(sha256.New, key)
	_, _ = m.Write([]byte(data))
	return m.Sum(nil)
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
