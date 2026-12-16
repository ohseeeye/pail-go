package s3uri

import (
	"net/url"
	"testing"
)

func TestEncode(t *testing.T) {
	tests := []struct {
		in          string
		encodeSlash bool
		want        string
	}{
		{"abc-123_456.789~", true, "abc-123_456.789~"},
		{"a/b c+d%e", false, "a/b%20c%2Bd%25e"},
		{"a/b c+d%e", true, "a%2Fb%20c%2Bd%25e"},
		{"blobs/sha256:deadbeef", false, "blobs/sha256%3Adeadbeef"},
		{"test$file.text", false, "test%24file.text"},
	}
	for _, tc := range tests {
		if got := Encode(tc.in, tc.encodeSlash); got != tc.want {
			t.Errorf("Encode(%q, %v) = %q, want %q", tc.in, tc.encodeSlash, got, tc.want)
		}
	}
}

func TestBuildURL(t *testing.T) {
	t.Run("path style with special key", func(t *testing.T) {
		ep, _ := url.Parse("http://127.0.0.1:9000")
		u, err := BuildURL(ep, true, "my-bucket", "nested/space + percent%/hello~world.txt", url.Values{"list-type": {"2"}})
		if err != nil {
			t.Fatal(err)
		}
		if u.Host != "127.0.0.1:9000" {
			t.Fatalf("got host %q", u.Host)
		}
		wantRawPath := "/my-bucket/nested/space%20%2B%20percent%25/hello~world.txt"
		if u.RawPath != wantRawPath {
			t.Fatalf("got RawPath %q, want %q", u.RawPath, wantRawPath)
		}
		if u.RawQuery != "list-type=2" {
			t.Fatalf("got RawQuery %q, want %q", u.RawQuery, "list-type=2")
		}
	})

	t.Run("virtual hosted style", func(t *testing.T) {
		ep, _ := url.Parse("https://s3.us-east-1.amazonaws.com")
		u, err := BuildURL(ep, false, "examplebucket", "dir/file.bin", nil)
		if err != nil {
			t.Fatal(err)
		}
		if u.Host != "examplebucket.s3.us-east-1.amazonaws.com" {
			t.Fatalf("got host %q", u.Host)
		}
		if u.RawPath != "/dir/file.bin" {
			t.Fatalf("got RawPath %q", u.RawPath)
		}
	})

	t.Run("canonical host strips default ports", func(t *testing.T) {
		uHTTPS, _ := url.Parse("https://example.com:443/a")
		if got := CanonicalHost(uHTTPS, ""); got != "example.com" {
			t.Fatalf("got %q, want example.com", got)
		}
		uHTTP, _ := url.Parse("http://example.com:80/a")
		if got := CanonicalHost(uHTTP, ""); got != "example.com" {
			t.Fatalf("got %q, want example.com", got)
		}
		uCustom, _ := url.Parse("http://127.0.0.1:9000/a")
		if got := CanonicalHost(uCustom, ""); got != "127.0.0.1:9000" {
			t.Fatalf("got %q, want 127.0.0.1:9000", got)
		}
	})
}
