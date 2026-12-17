package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	defaultMetadataTimeout = 2 * time.Second
	defaultSTSTimeout      = 10 * time.Second
)

// Env returns a [CredentialsProvider] that reads standard AWS environment
// variables (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, and optional
// AWS_SESSION_TOKEN) on each call.
func Env() CredentialsProvider {
	return CredentialsFunc(func(context.Context) (Credentials, error) {
		ak := os.Getenv("AWS_ACCESS_KEY_ID")
		sk := os.Getenv("AWS_SECRET_ACCESS_KEY")
		if ak == "" || sk == "" {
			return Credentials{}, errors.New("auth: AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be set")
		}
		return Credentials{
			AccessKeyID:     ak,
			SecretAccessKey: sk,
			SessionToken:    os.Getenv("AWS_SESSION_TOKEN"),
		}, nil
	})
}

// DefaultAWS returns a cached credential provider following the standard AWS
// runtime precedence:
//
//  1. Environment variables (AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY)
//  2. ECS Task Roles / EKS Pod Identity (AWS_CONTAINER_CREDENTIALS_*)
//  3. EKS IRSA / OIDC Web Identity (AWS_ROLE_ARN + AWS_WEB_IDENTITY_TOKEN_FILE)
//  4. EC2 Instance Metadata Service v2 (IMDSv2)
func DefaultAWS(region string) CredentialsProvider {
	return Cached(Chain(
		Env(),
		Container(nil),
		WebIdentity(&WebIdentityOptions{Region: region}),
		IMDS(nil),
	), nil)
}

// IMDSOptions configures [IMDS].
type IMDSOptions struct {
	// Endpoint overrides the IMDSv2 base URL. Defaults to
	// AWS_EC2_METADATA_SERVICE_ENDPOINT or "http://169.254.169.254".
	Endpoint string

	// RoleName skips the role discovery request when already known.
	RoleName string

	// Transport overrides the HTTP RoundTripper.
	Transport http.RoundTripper

	// Timeout limits each IMDS HTTP call. Defaults to 2s.
	Timeout time.Duration

	// RefreshBuffer controls early credential refresh. Defaults to 5m.
	RefreshBuffer time.Duration
}

type awsMetadataCredsJSON struct {
	Code            string `json:"Code"`
	Message         string `json:"Message"`
	AccessKeyID     string `json:"AccessKeyId"`
	SecretAccessKey string `json:"SecretAccessKey"`
	Token           string `json:"Token"`
	Expiration      string `json:"Expiration"`
}

// IMDS returns a cached [CredentialsProvider] that retrieves EC2 instance role
// credentials via AWS IMDSv2 (session token required).
func IMDS(opts *IMDSOptions) CredentialsProvider {
	var o IMDSOptions
	if opts != nil {
		o = *opts
	}
	client := metadataHTTPClient(o.Transport, o.Timeout, defaultMetadataTimeout)
	raw := CredentialsFunc(func(ctx context.Context) (Credentials, error) {
		if strings.EqualFold(os.Getenv("AWS_EC2_METADATA_DISABLED"), "true") {
			return Credentials{}, errors.New("auth: IMDS disabled via AWS_EC2_METADATA_DISABLED")
		}
		endpoint := strings.TrimSuffix(o.Endpoint, "/")
		if endpoint == "" {
			endpoint = strings.TrimSuffix(os.Getenv("AWS_EC2_METADATA_SERVICE_ENDPOINT"), "/")
		}
		if endpoint == "" {
			endpoint = "http://169.254.169.254"
		}

		// Step 1: Acquire IMDSv2 session token.
		tokReq, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint+"/latest/api/token", nil)
		if err != nil {
			return Credentials{}, err
		}
		tokReq.Header.Set("X-aws-ec2-metadata-token-ttl-seconds", "21600")
		tokResp, err := client.Do(tokReq)
		if err != nil {
			return Credentials{}, fmt.Errorf("auth: IMDSv2 token request: %w", err)
		}
		tokBytes, readErr := io.ReadAll(io.LimitReader(tokResp.Body, 4096))
		_ = tokResp.Body.Close()
		if readErr != nil {
			return Credentials{}, fmt.Errorf("auth: read IMDSv2 token: %w", readErr)
		}
		if tokResp.StatusCode != http.StatusOK {
			return Credentials{}, fmt.Errorf("auth: IMDSv2 token status %d", tokResp.StatusCode)
		}
		imdsToken := strings.TrimSpace(string(tokBytes))

		// Step 2: Discover IAM role name if not provided.
		roleName := o.RoleName
		if roleName == "" {
			roleReq, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/latest/meta-data/iam/security-credentials/", nil)
			if err != nil {
				return Credentials{}, err
			}
			roleReq.Header.Set("X-aws-ec2-metadata-token", imdsToken)
			roleResp, err := client.Do(roleReq)
			if err != nil {
				return Credentials{}, fmt.Errorf("auth: IMDS role list: %w", err)
			}
			roleBytes, readErr := io.ReadAll(io.LimitReader(roleResp.Body, 4096))
			_ = roleResp.Body.Close()
			if readErr != nil {
				return Credentials{}, fmt.Errorf("auth: read IMDS role list: %w", readErr)
			}
			if roleResp.StatusCode != http.StatusOK {
				return Credentials{}, fmt.Errorf("auth: IMDS role list status %d", roleResp.StatusCode)
			}
			for _, line := range strings.Split(string(roleBytes), "\n") {
				if trimmed := strings.TrimSpace(line); trimmed != "" {
					roleName = trimmed
					break
				}
			}
			if roleName == "" {
				return Credentials{}, errors.New("auth: no IAM role attached to instance")
			}
		}

		// Step 3: Fetch temporary credentials for the role.
		credURL := endpoint + "/latest/meta-data/iam/security-credentials/" + url.PathEscape(roleName)
		credReq, err := http.NewRequestWithContext(ctx, http.MethodGet, credURL, nil)
		if err != nil {
			return Credentials{}, err
		}
		credReq.Header.Set("X-aws-ec2-metadata-token", imdsToken)
		credResp, err := client.Do(credReq)
		if err != nil {
			return Credentials{}, fmt.Errorf("auth: IMDS credentials request: %w", err)
		}
		defer func() {
			drainBody(credResp.Body)
			_ = credResp.Body.Close()
		}()
		if credResp.StatusCode != http.StatusOK {
			return Credentials{}, fmt.Errorf("auth: IMDS credentials status %d", credResp.StatusCode)
		}

		var payload awsMetadataCredsJSON
		if err := json.NewDecoder(io.LimitReader(credResp.Body, 64<<10)).Decode(&payload); err != nil {
			return Credentials{}, fmt.Errorf("auth: decode IMDS credentials: %w", err)
		}
		if payload.Code != "" && payload.Code != "Success" {
			return Credentials{}, fmt.Errorf("auth: IMDS credentials error %s: %s", payload.Code, payload.Message)
		}
		return parseMetadataCreds(payload)
	})
	return Cached(raw, &CacheOptions{RefreshBuffer: o.RefreshBuffer})
}

// ContainerOptions configures [Container] for ECS Task Roles and EKS Pod Identity.
type ContainerOptions struct {
	// URI overrides AWS_CONTAINER_CREDENTIALS_RELATIVE_URI / AWS_CONTAINER_CREDENTIALS_FULL_URI.
	URI string

	// AuthorizationToken overrides AWS_CONTAINER_AUTHORIZATION_TOKEN.
	AuthorizationToken string

	// AuthorizationTokenFile overrides AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE.
	AuthorizationTokenFile string

	Transport     http.RoundTripper
	Timeout       time.Duration
	RefreshBuffer time.Duration
}

// Container returns a cached [CredentialsProvider] supporting AWS ECS Task
// Roles and EKS Pod Identity container credential endpoints.
func Container(opts *ContainerOptions) CredentialsProvider {
	var o ContainerOptions
	if opts != nil {
		o = *opts
	}
	client := metadataHTTPClient(o.Transport, o.Timeout, defaultMetadataTimeout)
	raw := CredentialsFunc(func(ctx context.Context) (Credentials, error) {
		targetURI := o.URI
		if targetURI == "" {
			if rel := os.Getenv("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"); rel != "" {
				targetURI = "http://169.254.170.2" + rel
			} else if full := os.Getenv("AWS_CONTAINER_CREDENTIALS_FULL_URI"); full != "" {
				targetURI = full
			}
		}
		if targetURI == "" {
			return Credentials{}, errors.New("auth: container credentials URI not configured")
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURI, nil)
		if err != nil {
			return Credentials{}, err
		}

		authTok := o.AuthorizationToken
		if authTok == "" {
			tokFile := o.AuthorizationTokenFile
			if tokFile == "" {
				tokFile = os.Getenv("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE")
			}
			if tokFile != "" {
				data, err := os.ReadFile(tokFile) //nolint:gosec // path is caller- or AWS-env-configured token file
				if err != nil {
					return Credentials{}, fmt.Errorf("auth: read container auth token file: %w", err)
				}
				authTok = strings.TrimSpace(string(data))
			} else {
				authTok = os.Getenv("AWS_CONTAINER_AUTHORIZATION_TOKEN")
			}
		}
		if authTok != "" {
			req.Header.Set("Authorization", authTok)
		}

		resp, err := client.Do(req)
		if err != nil {
			return Credentials{}, fmt.Errorf("auth: container credentials request: %w", err)
		}
		defer func() {
			drainBody(resp.Body)
			_ = resp.Body.Close()
		}()
		if resp.StatusCode != http.StatusOK {
			return Credentials{}, fmt.Errorf("auth: container credentials status %d", resp.StatusCode)
		}

		var payload awsMetadataCredsJSON
		if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&payload); err != nil {
			return Credentials{}, fmt.Errorf("auth: decode container credentials: %w", err)
		}
		return parseMetadataCreds(payload)
	})
	return Cached(raw, &CacheOptions{RefreshBuffer: o.RefreshBuffer})
}

// WebIdentityOptions configures [WebIdentity] for EKS IRSA and OIDC federation
// via sts:AssumeRoleWithWebIdentity.
type WebIdentityOptions struct {
	// RoleARN defaults to AWS_ROLE_ARN.
	RoleARN string

	// TokenFile defaults to AWS_WEB_IDENTITY_TOKEN_FILE. Re-read on each refresh.
	TokenFile string

	// SessionName defaults to AWS_ROLE_SESSION_NAME or "pail".
	SessionName string

	// Region defaults to AWS_REGION, AWS_DEFAULT_REGION, or "us-east-1".
	Region string

	// Endpoint overrides the STS endpoint URL (defaults to https://sts.<region>.amazonaws.com/).
	Endpoint string

	// Duration optionally requests a custom session duration.
	Duration time.Duration

	Transport     http.RoundTripper
	Timeout       time.Duration
	RefreshBuffer time.Duration
}

type stsCredentialsXML struct {
	AccessKeyID     string `xml:"AccessKeyId"`
	SecretAccessKey string `xml:"SecretAccessKey"`
	SessionToken    string `xml:"SessionToken"`
	Expiration      string `xml:"Expiration"`
}

type assumeRoleWithWebIdentityResponse struct {
	Credentials stsCredentialsXML `xml:"AssumeRoleWithWebIdentityResult>Credentials"`
}

type assumeRoleResponse struct {
	Credentials stsCredentialsXML `xml:"AssumeRoleResult>Credentials"`
}

type stsErrorResponse struct {
	Code    string `xml:"Error>Code"`
	Message string `xml:"Error>Message"`
}

// WebIdentity returns a cached [CredentialsProvider] that exchanges an
// OIDC/Kubernetes projected JWT for temporary AWS credentials via
// sts:AssumeRoleWithWebIdentity (EKS IRSA).
func WebIdentity(opts *WebIdentityOptions) CredentialsProvider {
	var o WebIdentityOptions
	if opts != nil {
		o = *opts
	}
	client := metadataHTTPClient(o.Transport, o.Timeout, defaultSTSTimeout)
	raw := CredentialsFunc(func(ctx context.Context) (Credentials, error) {
		roleARN := o.RoleARN
		if roleARN == "" {
			roleARN = os.Getenv("AWS_ROLE_ARN")
		}
		tokenFile := o.TokenFile
		if tokenFile == "" {
			tokenFile = os.Getenv("AWS_WEB_IDENTITY_TOKEN_FILE")
		}
		if roleARN == "" || tokenFile == "" {
			return Credentials{}, errors.New("auth: AWS_ROLE_ARN and AWS_WEB_IDENTITY_TOKEN_FILE must be set")
		}
		tokenBytes, err := os.ReadFile(tokenFile) //nolint:gosec // path is caller- or AWS-env-configured JWT file
		if err != nil {
			return Credentials{}, fmt.Errorf("auth: read web identity token file: %w", err)
		}
		webToken := strings.TrimSpace(string(tokenBytes))

		sessionName := o.SessionName
		if sessionName == "" {
			sessionName = os.Getenv("AWS_ROLE_SESSION_NAME")
		}
		if sessionName == "" {
			sessionName = "pail"
		}

		endpoint := stsEndpoint(o.Endpoint, o.Region)
		form := url.Values{
			"Action":           {"AssumeRoleWithWebIdentity"},
			"Version":          {"2011-06-15"},
			"RoleArn":          {roleARN},
			"RoleSessionName":  {sessionName},
			"WebIdentityToken": {webToken},
		}
		if o.Duration > 0 {
			form.Set("DurationSeconds", strconv.Itoa(int(o.Duration/time.Second)))
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
		if err != nil {
			return Credentials{}, err
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

		resp, err := client.Do(req)
		if err != nil {
			return Credentials{}, fmt.Errorf("auth: sts AssumeRoleWithWebIdentity: %w", err)
		}
		defer func() {
			drainBody(resp.Body)
			_ = resp.Body.Close()
		}()
		if resp.StatusCode != http.StatusOK {
			return Credentials{}, parseSTSError(resp)
		}

		var out assumeRoleWithWebIdentityResponse
		if err := xml.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&out); err != nil {
			return Credentials{}, fmt.Errorf("auth: decode AssumeRoleWithWebIdentity response: %w", err)
		}
		return parseSTSCreds(out.Credentials)
	})
	return Cached(raw, &CacheOptions{RefreshBuffer: o.RefreshBuffer})
}

// AssumeRoleOptions configures [AssumeRole].
type AssumeRoleOptions struct {
	SessionName   string
	ExternalID    string
	Endpoint      string
	Duration      time.Duration
	Transport     http.RoundTripper
	Timeout       time.Duration
	RefreshBuffer time.Duration
}

// AssumeRole returns a cached [CredentialsProvider] that calls sts:AssumeRole
// signed with base credentials, enabling IAM role chaining and cross-account
// S3 access without importing the AWS SDK.
func AssumeRole(base CredentialsProvider, roleARN, region string, opts *AssumeRoleOptions) CredentialsProvider {
	var o AssumeRoleOptions
	if opts != nil {
		o = *opts
	}
	client := metadataHTTPClient(o.Transport, o.Timeout, defaultSTSTimeout)
	effRegion := resolveAWSRegion(region)
	signer := NewSigV4(base, effRegion, &SigV4Options{Service: "sts"})

	raw := CredentialsFunc(func(ctx context.Context) (Credentials, error) {
		if base == nil || roleARN == "" {
			return Credentials{}, errors.New("auth: AssumeRole requires base credentials and roleARN")
		}
		sessionName := o.SessionName
		if sessionName == "" {
			sessionName = "pail"
		}
		form := url.Values{
			"Action":          {"AssumeRole"},
			"Version":         {"2011-06-15"},
			"RoleArn":         {roleARN},
			"RoleSessionName": {sessionName},
		}
		if o.ExternalID != "" {
			form.Set("ExternalId", o.ExternalID)
		}
		if o.Duration > 0 {
			form.Set("DurationSeconds", strconv.Itoa(int(o.Duration/time.Second)))
		}
		payload := []byte(form.Encode())
		endpoint := stsEndpoint(o.Endpoint, effRegion)

		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
		if err != nil {
			return Credentials{}, err
		}
		req.ContentLength = int64(len(payload))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		if err := signer.Authorize(ctx, req, sha256Hex(payload)); err != nil {
			return Credentials{}, err
		}

		resp, err := client.Do(req)
		if err != nil {
			return Credentials{}, fmt.Errorf("auth: sts AssumeRole: %w", err)
		}
		defer func() {
			drainBody(resp.Body)
			_ = resp.Body.Close()
		}()
		if resp.StatusCode != http.StatusOK {
			return Credentials{}, parseSTSError(resp)
		}

		var out assumeRoleResponse
		if err := xml.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&out); err != nil {
			return Credentials{}, fmt.Errorf("auth: decode AssumeRole response: %w", err)
		}
		return parseSTSCreds(out.Credentials)
	})
	return Cached(raw, &CacheOptions{RefreshBuffer: o.RefreshBuffer})
}

func metadataHTTPClient(transport http.RoundTripper, timeout, fallback time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = fallback
	}
	return &http.Client{
		Transport: transport,
		Timeout:   timeout,
	}
}

func resolveAWSRegion(region string) string {
	if region != "" {
		return region
	}
	if r := os.Getenv("AWS_REGION"); r != "" {
		return r
	}
	if r := os.Getenv("AWS_DEFAULT_REGION"); r != "" {
		return r
	}
	return "us-east-1"
}

func stsEndpoint(override, region string) string {
	if override != "" {
		return override
	}
	return fmt.Sprintf("https://sts.%s.amazonaws.com/", resolveAWSRegion(region))
}

func parseSTSError(resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	var xerr stsErrorResponse
	if xml.Unmarshal(body, &xerr) == nil && xerr.Code != "" {
		return fmt.Errorf("auth: STS error %s (%d): %s", xerr.Code, resp.StatusCode, xerr.Message)
	}
	return fmt.Errorf("auth: STS status %d", resp.StatusCode)
}

func parseMetadataCreds(p awsMetadataCredsJSON) (Credentials, error) {
	if p.AccessKeyID == "" || p.SecretAccessKey == "" {
		return Credentials{}, errors.New("auth: metadata endpoint returned empty credentials")
	}
	return Credentials{
		AccessKeyID:     p.AccessKeyID,
		SecretAccessKey: p.SecretAccessKey,
		SessionToken:    p.Token,
		Expires:         parseTimestamp(p.Expiration),
	}, nil
}

func parseSTSCreds(c stsCredentialsXML) (Credentials, error) {
	if c.AccessKeyID == "" || c.SecretAccessKey == "" {
		return Credentials{}, errors.New("auth: STS returned empty credentials")
	}
	return Credentials{
		AccessKeyID:     c.AccessKeyID,
		SecretAccessKey: c.SecretAccessKey,
		SessionToken:    c.SessionToken,
		Expires:         parseTimestamp(c.Expiration),
	}, nil
}

func parseTimestamp(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, http.TimeFormat} {
		if t, err := time.Parse(layout, s); err == nil {
			return t
		}
	}
	return time.Time{}
}
