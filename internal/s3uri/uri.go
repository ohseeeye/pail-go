// Package s3uri implements RFC 3986 URI encoding, S3 request URL building,
// and canonical host/query formatting shared by the root client and auth.
package s3uri

import (
	"errors"
	"net"
	"net/url"
	"sort"
	"strings"
)

// Encode percent-encodes s per RFC 3986 (AWS SigV4 UriEncode).
// Unreserved characters A-Z, a-z, 0-9, '-', '_', '.', '~' are not encoded.
// When encodeSlash is false, '/' is preserved as a path separator.
func Encode(s string, encodeSlash bool) string {
	var b strings.Builder
	b.Grow(len(s))
	const upperHex = "0123456789ABCDEF"
	for i := range len(s) {
		c := s[i]
		if isUnreserved(c) || (!encodeSlash && c == '/') {
			b.WriteByte(c)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(upperHex[c>>4])
		b.WriteByte(upperHex[c&0x0F])
	}
	return b.String()
}

func isUnreserved(c byte) bool {
	return (c >= 'A' && c <= 'Z') ||
		(c >= 'a' && c <= 'z') ||
		(c >= '0' && c <= '9') ||
		c == '-' || c == '_' || c == '.' || c == '~'
}

// CanonicalHost returns the Host header value for u, stripping default ports
// (:80 for http, :443 for https) per RFC 9110 and AWS SigV4.
func CanonicalHost(u *url.URL, overrideHost string) string {
	host := overrideHost
	if host == "" {
		host = u.Host
	}
	h, port, err := net.SplitHostPort(host)
	if err != nil {
		return host
	}
	if (u.Scheme == "http" && port == "80") || (u.Scheme == "https" && port == "443") {
		if strings.Contains(h, ":") {
			return "[" + h + "]"
		}
		return h
	}
	return host
}

// BuildURL constructs an S3 request URL for the optional bucket, key, and query.
// It populates both Path and RawPath so net/http sends the exact RFC 3986
// percent-encoded key without cleaning repeated slashes or dot segments.
func BuildURL(endpoint *url.URL, pathStyle bool, bucket, key string, query url.Values) (*url.URL, error) {
	u := *endpoint
	u.User = endpoint.User
	u.Fragment = ""

	basePath := strings.TrimSuffix(endpoint.Path, "/")
	baseRawPath := strings.TrimSuffix(endpoint.EscapedPath(), "/")
	if baseRawPath == "/" {
		baseRawPath = ""
	}

	var pathParts []string
	var rawParts []string
	if basePath != "" {
		pathParts = append(pathParts, basePath)
		rawParts = append(rawParts, baseRawPath)
	}

	if bucket != "" {
		if strings.ContainsAny(bucket, "/\\ \t\r\n") {
			return nil, errors.New("s3: invalid bucket name")
		}
		if pathStyle {
			pathParts = append(pathParts, "/"+bucket)
			rawParts = append(rawParts, "/"+Encode(bucket, true))
		} else {
			u.Host = bucket + "." + u.Host
		}
	}

	if key != "" {
		pathParts = append(pathParts, "/"+key)
		rawParts = append(rawParts, "/"+Encode(key, false))
	} else if len(pathParts) == 0 {
		pathParts = append(pathParts, "/")
		rawParts = append(rawParts, "/")
	}

	u.Path = strings.Join(pathParts, "")
	u.RawPath = strings.Join(rawParts, "")
	if len(query) > 0 {
		u.RawQuery = EncodeQuery(query)
	} else {
		u.RawQuery = ""
	}
	return &u, nil
}

// EncodeQuery encodes query parameters using RFC 3986 (%20 for spaces) in
// deterministic sorted key/value order.
func EncodeQuery(q url.Values) string {
	type kv struct{ k, v string }
	pairs := make([]kv, 0, len(q))
	for k, vals := range q {
		ek := Encode(k, true)
		if len(vals) == 0 {
			pairs = append(pairs, kv{ek, ""})
			continue
		}
		for _, v := range vals {
			pairs = append(pairs, kv{ek, Encode(v, true)})
		}
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].k == pairs[j].k {
			return pairs[i].v < pairs[j].v
		}
		return pairs[i].k < pairs[j].k
	})
	var b strings.Builder
	for i, p := range pairs {
		if i > 0 {
			b.WriteByte('&')
		}
		b.WriteString(p.k)
		b.WriteByte('=')
		b.WriteString(p.v)
	}
	return b.String()
}

// CanonicalRequestURI returns the SigV4 canonical URI for u.
// Per AWS S3 SigV4 rules, S3 does not normalize or double-encode the path.
func CanonicalRequestURI(u *url.URL, service string) string {
	if u.RawPath != "" {
		if service == "s3" {
			return u.RawPath
		}
		return Encode(u.RawPath, false)
	}
	if u.Path == "" {
		return "/"
	}
	encoded := Encode(u.Path, false)
	if service == "s3" {
		return encoded
	}
	return Encode(encoded, false)
}
