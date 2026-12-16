package auth

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestEnvCredentials(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "ak-env")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "sk-env")
	t.Setenv("AWS_SESSION_TOKEN", "st-env")

	creds, err := Env().Credentials(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if creds.AccessKeyID != "ak-env" || creds.SecretAccessKey != "sk-env" || creds.SessionToken != "st-env" {
		t.Fatalf("unexpected creds: %+v", creds)
	}
}

func TestIMDSv2(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/latest/api/token", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || r.Header.Get("X-aws-ec2-metadata-token-ttl-seconds") == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_, _ = io.WriteString(w, "imds-tok-1")
	})
	mux.HandleFunc("/latest/meta-data/iam/security-credentials/", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-aws-ec2-metadata-token") != "imds-tok-1" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.URL.Path == "/latest/meta-data/iam/security-credentials/" {
			_, _ = io.WriteString(w, "registry-role\n")
			return
		}
		if r.URL.Path == "/latest/meta-data/iam/security-credentials/registry-role" {
			exp := time.Now().UTC().Add(time.Hour).Format(time.RFC3339)
			_, _ = io.WriteString(w, `{"Code":"Success","AccessKeyId":"ASIAIMDS","SecretAccessKey":"imds-secret","Token":"imds-session","Expiration":"`+exp+`"}`)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})

	p := IMDS(&IMDSOptions{
		Endpoint:  "http://169.254.169.254",
		Transport: handlerTransport{h: mux},
	})
	creds, err := p.Credentials(context.Background())
	if err != nil {
		t.Fatalf("IMDS: %v", err)
	}
	if creds.AccessKeyID != "ASIAIMDS" || creds.SecretAccessKey != "imds-secret" || creds.SessionToken != "imds-session" || creds.Expires.IsZero() {
		t.Fatalf("unexpected IMDS creds: %+v", creds)
	}

	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	pDisabled := IMDS(&IMDSOptions{
		Endpoint:  "http://169.254.169.254",
		Transport: handlerTransport{h: mux},
	})
	if _, err := pDisabled.Credentials(context.Background()); err == nil {
		t.Fatal("expected error when AWS_EC2_METADATA_DISABLED=true")
	}
}

func TestContainerCredentials(t *testing.T) {
	tokFile := filepath.Join(t.TempDir(), "pod-identity-token")
	if err := os.WriteFile(tokFile, []byte("pod-auth-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/credentials", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "pod-auth-secret" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		exp := time.Now().UTC().Add(time.Hour).Format(time.RFC3339)
		_, _ = io.WriteString(w, `{"AccessKeyId":"ASIAPOD","SecretAccessKey":"pod-secret","Token":"pod-session","Expiration":"`+exp+`"}`)
	})

	p := Container(&ContainerOptions{
		URI:                    "http://169.254.170.23/v1/credentials",
		AuthorizationTokenFile: tokFile,
		Transport:              handlerTransport{h: mux},
	})
	creds, err := p.Credentials(context.Background())
	if err != nil {
		t.Fatalf("Container: %v", err)
	}
	if creds.AccessKeyID != "ASIAPOD" || creds.SessionToken != "pod-session" {
		t.Fatalf("unexpected container creds: %+v", creds)
	}
}

func TestWebIdentityAndAssumeRole(t *testing.T) {
	jwtFile := filepath.Join(t.TempDir(), "sa-token")
	if err := os.WriteFile(jwtFile, []byte("eyJhbGciOiJSUzI1NiJ9.payload.sig\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		vals, _ := url.ParseQuery(string(body))
		exp := time.Now().UTC().Add(time.Hour).Format(time.RFC3339)

		switch vals.Get("Action") {
		case "AssumeRoleWithWebIdentity":
			if vals.Get("RoleArn") != "arn:aws:iam::123:role/irsa" || vals.Get("WebIdentityToken") != "eyJhbGciOiJSUzI1NiJ9.payload.sig" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials>`+
				`<AccessKeyId>ASIAIRSA</AccessKeyId><SecretAccessKey>irsa-sk</SecretAccessKey><SessionToken>irsa-tok</SessionToken><Expiration>`+exp+`</Expiration>`+
				`</Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>`)

		case "AssumeRole":
			authHdr := r.Header.Get("Authorization")
			if !strings.HasPrefix(authHdr, "AWS4-HMAC-SHA256 ") || !strings.Contains(authHdr, "/us-west-2/sts/aws4_request") {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			if vals.Get("ExternalId") != "ext-42" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<AssumeRoleResponse><AssumeRoleResult><Credentials>`+
				`<AccessKeyId>ASIAASSUMED</AccessKeyId><SecretAccessKey>assumed-sk</SecretAccessKey><SessionToken>assumed-tok</SessionToken><Expiration>`+exp+`</Expiration>`+
				`</Credentials></AssumeRoleResult></AssumeRoleResponse>`)

		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	})

	irsa := WebIdentity(&WebIdentityOptions{
		RoleARN:   "arn:aws:iam::123:role/irsa",
		TokenFile: jwtFile,
		Region:    "us-west-2",
		Endpoint:  "https://sts.us-west-2.amazonaws.com/",
		Transport: handlerTransport{h: mux},
	})
	irsaCreds, err := irsa.Credentials(context.Background())
	if err != nil {
		t.Fatalf("WebIdentity: %v", err)
	}
	if irsaCreds.AccessKeyID != "ASIAIRSA" || irsaCreds.SessionToken != "irsa-tok" {
		t.Fatalf("unexpected IRSA creds: %+v", irsaCreds)
	}

	assumed := AssumeRole(irsa, "arn:aws:iam::999:role/cross-acct", "us-west-2", &AssumeRoleOptions{
		ExternalID: "ext-42",
		Endpoint:   "https://sts.us-west-2.amazonaws.com/",
		Transport:  handlerTransport{h: mux},
	})
	assumedCreds, err := assumed.Credentials(context.Background())
	if err != nil {
		t.Fatalf("AssumeRole: %v", err)
	}
	if assumedCreds.AccessKeyID != "ASIAASSUMED" || assumedCreds.SessionToken != "assumed-tok" {
		t.Fatalf("unexpected AssumeRole creds: %+v", assumedCreds)
	}
}
