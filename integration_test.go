//go:build integration

package pail_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ohseeeye/pail-go"
	"github.com/ohseeeye/pail-go/auth"
)

const (
	defaultSiloImage    = "docker.io/pgsty/silo:latest"
	defaultSiloUser     = "siloadmin"
	defaultSiloPass     = "siloadmin123"
	defaultSiloDomain   = "silo.local"
	defaultSeaweedImage = "docker.io/chrislusf/seaweedfs:latest"
	defaultSeaweedUser  = "seaweedadmin"
	defaultSeaweedPass  = "seaweedsecret123"
)

type testTarget struct {
	name          string
	endpoint      string
	hostPort      string // raw 127.0.0.1:<port> for virtual-hosted DialContext tests
	virtualDomain string // non-empty when backend supports virtual-hosted style on hostPort
	accessKey     string
	secretKey     string
	region        string
	pathStyle     bool
	bearer        string
}

func startSiloContainer(t *testing.T) testTarget {
	t.Helper()

	dockerBin, err := exec.LookPath("docker")
	if err != nil {
		t.Skip("docker not found in PATH")
	}

	image := os.Getenv("S3_TEST_SILO_IMAGE")
	if image == "" {
		image = defaultSiloImage
	}

	name := fmt.Sprintf("pail-silo-%d-%s", os.Getpid(), randomHex(t, 4))
	cmd := exec.Command(dockerBin,
		"run", "-d", "--rm",
		"--name", name,
		"-p", "127.0.0.1::9000",
		"-e", "MINIO_ROOT_USER="+defaultSiloUser,
		"-e", "MINIO_ROOT_PASSWORD="+defaultSiloPass,
		"-e", "MINIO_DOMAIN="+defaultSiloDomain,
		image,
		"server", "/data",
	)
	containerID := startDockerContainer(t, dockerBin, image, cmd)
	hostPort := inspectDockerPort(t, dockerBin, containerID, "9000/tcp")
	endpoint := "http://" + hostPort

	waitForHTTPReady(t, endpoint+"/minio/health/live", 30*time.Second)

	t.Logf("running integration suite against %s at %s", image, endpoint)
	return testTarget{
		name:          "silo",
		endpoint:      endpoint,
		hostPort:      hostPort,
		virtualDomain: defaultSiloDomain,
		accessKey:     defaultSiloUser,
		secretKey:     defaultSiloPass,
		region:        "us-east-1",
		pathStyle:     true,
	}
}

func startSeaweedFSContainer(t *testing.T) testTarget {
	t.Helper()

	dockerBin, err := exec.LookPath("docker")
	if err != nil {
		t.Skip("docker not found in PATH")
	}

	image := os.Getenv("S3_TEST_SEAWEEDFS_IMAGE")
	if image == "" {
		image = defaultSeaweedImage
	}

	name := fmt.Sprintf("pail-seaweed-%d-%s", os.Getpid(), randomHex(t, 4))
	cmd := exec.Command(dockerBin,
		"run", "-d", "--rm",
		"--name", name,
		"-p", "127.0.0.1::8333",
		"-e", "AWS_ACCESS_KEY_ID="+defaultSeaweedUser,
		"-e", "AWS_SECRET_ACCESS_KEY="+defaultSeaweedPass,
		image,
		"mini", "-dir=/data",
	)
	containerID := startDockerContainer(t, dockerBin, image, cmd)
	hostPort := inspectDockerPort(t, dockerBin, containerID, "8333/tcp")
	endpoint := "http://" + hostPort

	tgt := testTarget{
		name:      "seaweedfs",
		endpoint:  endpoint,
		hostPort:  hostPort,
		accessKey: defaultSeaweedUser,
		secretKey: defaultSeaweedPass,
		region:    "us-east-1",
		pathStyle: true,
	}
	waitForS3Ready(t, tgt, 45*time.Second)

	t.Logf("running integration suite against %s at %s", image, endpoint)
	return tgt
}

func startDockerContainer(t *testing.T, dockerBin, image string, cmd *exec.Cmd) string {
	t.Helper()
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("start %s container: %v\n%s%s", image, err, string(out), stderr.String())
	}
	containerID := strings.TrimSpace(string(out))

	t.Cleanup(func() {
		if t.Failed() {
			if logs, err := exec.Command(dockerBin, "logs", "--tail", "80", containerID).CombinedOutput(); err == nil {
				t.Logf("%s container logs:\n%s", image, string(logs))
			}
		}
		_ = exec.Command(dockerBin, "rm", "-f", containerID).Run()
	})
	return containerID
}

func inspectDockerPort(t *testing.T, dockerBin, containerID, portSpec string) string {
	t.Helper()
	portOut, err := exec.Command(dockerBin, "port", containerID, portSpec).CombinedOutput()
	if err != nil {
		t.Fatalf("inspect container port %s: %v\n%s", portSpec, err, string(portOut))
	}
	return strings.TrimSpace(strings.Split(strings.TrimSpace(string(portOut)), "\n")[0])
}

func waitForHTTPReady(t *testing.T, healthURL string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	client := &http.Client{Timeout: 2 * time.Second}
	var lastErr error
	for time.Now().Before(deadline) {
		resp, err := client.Get(healthURL)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
			lastErr = fmt.Errorf("status %d", resp.StatusCode)
		} else {
			lastErr = err
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s to become ready: %v", healthURL, lastErr)
}

func waitForS3Ready(t *testing.T, tgt testTarget, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	c := tgt.newClient(t, pail.PayloadAuto)
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := c.ListBuckets(ctx)
		cancel()
		if err == nil {
			return
		}
		lastErr = err
		time.Sleep(300 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for S3 endpoint %s to become ready: %v", tgt.endpoint, lastErr)
}

func (tgt testTarget) newClient(t *testing.T, payloadSigning pail.PayloadSigning) *pail.Client {
	t.Helper()
	c, err := pail.New(&pail.Options{
		Endpoint:       tgt.endpoint,
		Auth:           tgt.authorizer(),
		PathStyle:      tgt.pathStyle,
		PayloadSigning: payloadSigning,
	})
	if err != nil {
		t.Fatalf("pail.New: %v", err)
	}
	return c
}

func (tgt testTarget) authorizer() auth.Authorizer {
	switch {
	case tgt.bearer != "":
		tok := tgt.bearer
		return auth.Bearer(auth.TokenFunc(func(context.Context) (string, error) {
			return tok, nil
		}))
	case tgt.accessKey != "":
		return auth.StaticSigV4(tgt.accessKey, tgt.secretKey, "", tgt.region)
	default:
		return auth.NoAuth()
	}
}

func randomHex(t *testing.T, nBytes int) string {
	t.Helper()
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	return hex.EncodeToString(b)
}

func newTestBucket(t *testing.T, client *pail.Client) *pail.Bucket {
	t.Helper()
	name := "pail-test-" + randomHex(t, 6)
	ctx := context.Background()
	if err := client.CreateBucket(ctx, name); err != nil {
		t.Fatalf("CreateBucket(%q): %v", name, err)
	}
	return client.Bucket(name)
}

// TestS3Conformance runs the full S3 compatibility suite against external S3
// servers. By default it launches both pgsty/silo (MinIO fork) and SeaweedFS
// in ephemeral Docker containers; set S3_TEST_BACKEND=silo or
// S3_TEST_BACKEND=seaweedfs to run a single backend, or set S3_TEST_ENDPOINT
// to test any arbitrary S3 endpoint (AWS S3, GCS, R2, pail).
func TestS3Conformance(t *testing.T) {
	if ep := strings.TrimSpace(os.Getenv("S3_TEST_ENDPOINT")); ep != "" {
		region := os.Getenv("S3_TEST_REGION")
		if region == "" {
			region = "us-east-1"
		}
		pathStyle := os.Getenv("S3_TEST_PATH_STYLE") != "false"
		runConformanceSuite(t, testTarget{
			name:      "external",
			endpoint:  ep,
			accessKey: os.Getenv("S3_TEST_ACCESS_KEY"),
			secretKey: os.Getenv("S3_TEST_SECRET_KEY"),
			region:    region,
			pathStyle: pathStyle,
			bearer:    os.Getenv("S3_TEST_BEARER_TOKEN"),
		})
		return
	}

	backend := strings.ToLower(strings.TrimSpace(os.Getenv("S3_TEST_BACKEND")))
	switch backend {
	case "silo":
		t.Run("silo", func(t *testing.T) {
			runConformanceSuite(t, startSiloContainer(t))
		})
	case "seaweedfs", "seaweed":
		t.Run("seaweedfs", func(t *testing.T) {
			runConformanceSuite(t, startSeaweedFSContainer(t))
		})
	case "", "all":
		t.Run("silo", func(t *testing.T) {
			runConformanceSuite(t, startSiloContainer(t))
		})
		t.Run("seaweedfs", func(t *testing.T) {
			runConformanceSuite(t, startSeaweedFSContainer(t))
		})
	default:
		t.Fatalf("unknown S3_TEST_BACKEND %q (expected silo, seaweedfs, or all)", backend)
	}
}

func runConformanceSuite(t *testing.T, tgt testTarget) {
	client := tgt.newClient(t, pail.PayloadAuto)
	ctx := context.Background()

	t.Run("BucketLifecycle", func(t *testing.T) {
		bucketName := "pail-life-" + randomHex(t, 6)

		if err := client.HeadBucket(ctx, bucketName); !errors.Is(err, pail.ErrBucketNotFound) {
			t.Fatalf("HeadBucket missing: got %v, want ErrBucketNotFound", err)
		}

		if err := client.CreateBucket(ctx, bucketName); err != nil {
			t.Fatalf("CreateBucket: %v", err)
		}
		t.Cleanup(func() { _ = client.DeleteBucket(ctx, bucketName) })

		if err := client.HeadBucket(ctx, bucketName); err != nil {
			t.Fatalf("HeadBucket existing: %v", err)
		}

		buckets, err := client.ListBuckets(ctx)
		if err != nil {
			t.Fatalf("ListBuckets: %v", err)
		}
		found := false
		for _, b := range buckets {
			if b.Name == bucketName {
				found = true
			}
		}
		if !found {
			t.Fatalf("bucket %q not found in ListBuckets (%+v)", bucketName, buckets)
		}

		// Non-empty bucket cannot be deleted.
		b := client.Bucket(bucketName)
		if _, err := b.PutBytes(ctx, "keep.txt", []byte("x"), nil); err != nil {
			t.Fatalf("PutBytes: %v", err)
		}
		if err := client.DeleteBucket(ctx, bucketName); !errors.Is(err, pail.ErrBucketNotEmpty) {
			t.Fatalf("DeleteBucket non-empty: got %v, want ErrBucketNotEmpty", err)
		}

		if err := b.Delete(ctx, "keep.txt"); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		if err := client.DeleteBucket(ctx, bucketName); err != nil {
			t.Fatalf("DeleteBucket empty: %v", err)
		}
		if err := client.HeadBucket(ctx, bucketName); !errors.Is(err, pail.ErrBucketNotFound) {
			t.Fatalf("HeadBucket after delete: got %v, want ErrBucketNotFound", err)
		}
	})

	t.Run("ObjectCRUDAndMetadata", func(t *testing.T) {
		b := newTestBucket(t, client)
		var created []string
		t.Cleanup(func() {
			for _, k := range created {
				_ = b.Delete(ctx, k)
			}
			_ = client.DeleteBucket(ctx, b.Name())
		})

		if _, err := b.Stat(ctx, "missing/key"); !errors.Is(err, pail.ErrNotFound) {
			t.Fatalf("Stat missing: got %v, want ErrNotFound", err)
		}
		if _, err := b.Get(ctx, "missing/key", nil); !errors.Is(err, pail.ErrNotFound) {
			t.Fatalf("Get missing: got %v, want ErrNotFound", err)
		}

		// Tricky key characters: spaces, +, %, ~, :, $, XML special chars, UTF-8.
		keys := []string{
			"simple.txt",
			"blobs/sha256:deadbeef0123456789",
			"nested/space + percent%/hello~world$1.txt",
			"xml/a&b'c/héllo-世界.txt",
		}
		for i, key := range keys {
			created = append(created, key)
			payload := fmt.Appendf(nil, "payload-%d-%s", i, key)
			putInfo, err := b.PutBytes(ctx, key, payload, &pail.PutOptions{
				ContentType: "application/vnd.oci.image.manifest.v1+json",
				Metadata: map[string]string{
					"Digest": "sha256:abc123",
					"Index":  fmt.Sprintf("%d", i),
				},
			})
			if err != nil {
				t.Fatalf("PutBytes(%q): %v", key, err)
			}
			if putInfo.ETag == "" {
				t.Fatalf("PutBytes(%q): empty ETag", key)
			}

			statInfo, err := b.Stat(ctx, key)
			if err != nil {
				t.Fatalf("Stat(%q): %v", key, err)
			}
			if statInfo.Size != int64(len(payload)) {
				t.Fatalf("Stat(%q).Size = %d, want %d", key, statInfo.Size, len(payload))
			}
			if statInfo.ETag != putInfo.ETag {
				t.Fatalf("Stat(%q).ETag = %q, want %q", key, statInfo.ETag, putInfo.ETag)
			}
			if statInfo.ContentType != "application/vnd.oci.image.manifest.v1+json" {
				t.Fatalf("Stat(%q).ContentType = %q", key, statInfo.ContentType)
			}
			if statInfo.Metadata["digest"] != "sha256:abc123" || statInfo.Metadata["index"] != fmt.Sprintf("%d", i) {
				t.Fatalf("Stat(%q).Metadata = %+v", key, statInfo.Metadata)
			}
			if statInfo.LastModified.IsZero() {
				t.Fatalf("Stat(%q).LastModified is zero", key)
			}

			rc, err := b.Get(ctx, key, nil)
			if err != nil {
				t.Fatalf("Get(%q): %v", key, err)
			}
			got, err := io.ReadAll(rc)
			_ = rc.Close()
			if err != nil {
				t.Fatalf("ReadAll(%q): %v", key, err)
			}
			if !bytes.Equal(got, payload) {
				t.Fatalf("Get(%q) body mismatch: got %q, want %q", key, got, payload)
			}
			if rc.Info().Size != int64(len(payload)) || rc.Info().ETag != putInfo.ETag {
				t.Fatalf("Get(%q).Info = %+v", key, rc.Info())
			}
		}

		// Empty (0-byte) object.
		created = append(created, "empty.bin")
		if _, err := b.PutBytes(ctx, "empty.bin", nil, nil); err != nil {
			t.Fatalf("PutBytes empty: %v", err)
		}
		statEmpty, err := b.Stat(ctx, "empty.bin")
		if err != nil || statEmpty.Size != 0 {
			t.Fatalf("Stat empty = %+v, %v", statEmpty, err)
		}
		rc, err := b.Get(ctx, "empty.bin", nil)
		if err != nil {
			t.Fatalf("Get empty: %v", err)
		}
		data, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil || len(data) != 0 {
			t.Fatalf("Get empty read = %q, %v", data, err)
		}

		// Idempotent Delete.
		if err := b.Delete(ctx, "empty.bin"); err != nil {
			t.Fatalf("Delete existing: %v", err)
		}
		if err := b.Delete(ctx, "empty.bin"); err != nil {
			t.Fatalf("Delete already deleted: %v", err)
		}
		if err := b.Delete(ctx, "never-existed"); err != nil {
			t.Fatalf("Delete nonexistent: %v", err)
		}
	})

	t.Run("GetRange", func(t *testing.T) {
		b := newTestBucket(t, client)
		t.Cleanup(func() {
			_ = b.Delete(ctx, "alphabet.txt")
			_ = client.DeleteBucket(ctx, b.Name())
		})

		content := []byte("abcdefghijklmnopqrstuvwxyz0123456789")
		if _, err := b.PutBytes(ctx, "alphabet.txt", content, nil); err != nil {
			t.Fatalf("PutBytes: %v", err)
		}

		cases := []struct {
			name   string
			o0, o1 int64
			want   string
		}{
			{"prefix", 0, 5, "abcde"},
			{"middle", 10, 16, "klmnop"},
			{"open_ended", 26, -1, "0123456789"},
			{"clamped_end", 30, 999, "456789"},
			{"empty", 5, 5, ""},
			{"full", 0, -1, string(content)},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				rc, err := b.GetRange(ctx, "alphabet.txt", tc.o0, tc.o1, nil)
				if err != nil {
					t.Fatalf("GetRange(%d, %d): %v", tc.o0, tc.o1, err)
				}
				got, err := io.ReadAll(rc)
				_ = rc.Close()
				if err != nil {
					t.Fatalf("ReadAll: %v", err)
				}
				if string(got) != tc.want {
					t.Fatalf("got %q, want %q", got, tc.want)
				}
				if rc.Info().Size != int64(len(content)) {
					t.Fatalf("Info().Size = %d, want %d", rc.Info().Size, len(content))
				}
			})
		}

		if _, err := b.GetRange(ctx, "alphabet.txt", int64(len(content)+10), -1, nil); !errors.Is(err, pail.ErrInvalidRange) {
			t.Fatalf("out-of-bounds range: got %v, want ErrInvalidRange", err)
		}
		if _, err := b.GetRange(ctx, "alphabet.txt", 10, 5, nil); !errors.Is(err, pail.ErrInvalidRange) {
			t.Fatalf("inverted range: got %v, want ErrInvalidRange", err)
		}
	})

	t.Run("ConditionalWritesAndReads", func(t *testing.T) {
		b := newTestBucket(t, client)
		t.Cleanup(func() {
			_, _ = b.DeleteMany(ctx, []string{"tag/latest", "tag/multipart"}, nil)
			_ = client.DeleteBucket(ctx, b.Name())
		})

		info1, err := b.PutBytes(ctx, "tag/latest", []byte("v1"), &pail.PutOptions{
			IfNoneMatch: "*",
		})
		if err != nil {
			t.Fatalf("PutBytes IfNoneMatch=*: %v", err)
		}

		if _, err := b.PutBytes(ctx, "tag/latest", []byte("v2"), &pail.PutOptions{
			IfNoneMatch: "*",
		}); !errors.Is(err, pail.ErrPreconditionFailed) {
			t.Fatalf("duplicate IfNoneMatch=*: got %v, want ErrPreconditionFailed", err)
		}

		rc, err := b.Get(ctx, "tag/latest", &pail.GetOptions{IfMatch: info1.ETag})
		if err != nil {
			t.Fatalf("Get IfMatch matching: %v", err)
		}
		_ = rc.Close()

		if _, err := b.Get(ctx, "tag/latest", &pail.GetOptions{IfMatch: `"0000000000000000"`}); !errors.Is(err, pail.ErrPreconditionFailed) {
			t.Fatalf("Get IfMatch stale: got %v, want ErrPreconditionFailed", err)
		}

		if _, err := b.PutBytes(ctx, "tag/latest", []byte("v2"), &pail.PutOptions{
			IfMatch: `"0000000000000000"`,
		}); !errors.Is(err, pail.ErrPreconditionFailed) {
			t.Fatalf("PutBytes IfMatch stale: got %v, want ErrPreconditionFailed", err)
		}

		info2, err := b.PutBytes(ctx, "tag/latest", []byte("v2"), &pail.PutOptions{
			IfMatch: info1.ETag,
		})
		if err != nil {
			t.Fatalf("PutBytes IfMatch valid: %v", err)
		}
		if info2.ETag == info1.ETag {
			t.Fatalf("expected new ETag after overwrite, still %q", info2.ETag)
		}

		// Conditional ObjectWriter Commit (fast path).
		wCond, err := b.OpenWriter(ctx, "tag/latest", &pail.WriterOptions{IfNoneMatch: "*"})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = wCond.Cancel() }()
		if _, err := wCond.Write([]byte("conflict")); err != nil {
			t.Fatal(err)
		}
		if _, err := wCond.Commit(); !errors.Is(err, pail.ErrPreconditionFailed) {
			t.Fatalf("ObjectWriter Commit IfNoneMatch=*: got %v, want ErrPreconditionFailed", err)
		}
	})

	t.Run("PayloadSigningModesAndStreamingPut", func(t *testing.T) {
		b := newTestBucket(t, client)
		keys := []string{"auto-seek", "auto-buf", "auto-stream", "unsigned-2m", "signed-stream"}
		t.Cleanup(func() {
			for _, k := range keys {
				_ = b.Delete(ctx, k)
			}
			_ = client.DeleteBucket(ctx, b.Name())
		})

		if _, err := b.Put(ctx, "auto-seek", strings.NewReader("seekable-data"), nil); err != nil {
			t.Fatalf("Put seekable: %v", err)
		}
		if _, err := b.Put(ctx, "auto-buf", bytes.NewBufferString("buffer-data"), nil); err != nil {
			t.Fatalf("Put bytes.Buffer: %v", err)
		}
		if _, err := b.Put(ctx, "auto-stream", io.NopCloser(strings.NewReader("streamed-unsigned")), &pail.PutOptions{
			Size: int64(len("streamed-unsigned")),
		}); err != nil {
			t.Fatalf("Put unbuffered stream: %v", err)
		}

		big := make([]byte, 2<<20)
		if _, err := rand.Read(big); err != nil {
			t.Fatal(err)
		}
		wantSum := sha256.Sum256(big)

		unsignedBucket := tgt.newClient(t, pail.PayloadUnsigned).Bucket(b.Name())
		if _, err := unsignedBucket.Put(ctx, "unsigned-2m", bytes.NewReader(big), nil); err != nil {
			t.Fatalf("Put 2MiB unsigned: %v", err)
		}
		rc, err := unsignedBucket.Get(ctx, "unsigned-2m", nil)
		if err != nil {
			t.Fatalf("Get 2MiB: %v", err)
		}
		h := sha256.New()
		n, err := io.Copy(h, rc)
		_ = rc.Close()
		if err != nil || n != int64(len(big)) {
			t.Fatalf("Read 2MiB: n=%d err=%v", n, err)
		}
		if !bytes.Equal(h.Sum(nil), wantSum[:]) {
			t.Fatalf("2MiB SHA-256 mismatch")
		}

		signedBucket := tgt.newClient(t, pail.PayloadSigned).Bucket(b.Name())
		if _, err := signedBucket.Put(ctx, "signed-stream", io.NopCloser(strings.NewReader("strict-signed")), nil); err != nil {
			t.Fatalf("Put PayloadSigned: %v", err)
		}
		rc, err = signedBucket.Get(ctx, "signed-stream", nil)
		if err != nil {
			t.Fatalf("Get signed-stream: %v", err)
		}
		got, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil || string(got) != "strict-signed" {
			t.Fatalf("signed-stream = %q, %v", got, err)
		}
	})

	t.Run("AccessDeniedWithBadCredentials", func(t *testing.T) {
		if tgt.accessKey == "" {
			t.Skip("skipping auth rejection check on unauthenticated target")
		}
		badClient, err := pail.New(&pail.Options{
			Endpoint:  tgt.endpoint,
			PathStyle: tgt.pathStyle,
			Auth:      auth.StaticSigV4("wrong-key", "wrong-secret", "", tgt.region),
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := badClient.ListBuckets(ctx); !errors.Is(err, pail.ErrAccessDenied) {
			t.Fatalf("bad creds ListBuckets: got %v, want ErrAccessDenied", err)
		}
	})

	t.Run("ConcurrentOperations", func(t *testing.T) {
		b := newTestBucket(t, client)
		const workers = 8
		t.Cleanup(func() {
			for i := range workers {
				_ = b.Delete(ctx, fmt.Sprintf("conc/%d", i))
			}
			_ = client.DeleteBucket(ctx, b.Name())
		})

		var wg sync.WaitGroup
		errs := make(chan error, workers)
		for i := range workers {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				key := fmt.Sprintf("conc/%d", id)
				payload := fmt.Appendf(nil, "worker-%d-payload", id)
				if _, err := b.PutBytes(ctx, key, payload, nil); err != nil {
					errs <- fmt.Errorf("worker %d PutBytes: %w", id, err)
					return
				}
				if info, err := b.Stat(ctx, key); err != nil || info.Size != int64(len(payload)) {
					errs <- fmt.Errorf("worker %d Stat: info=%+v err=%w", id, info, err)
					return
				}
				rc, err := b.Get(ctx, key, nil)
				if err != nil {
					errs <- fmt.Errorf("worker %d Get: %w", id, err)
					return
				}
				got, err := io.ReadAll(rc)
				_ = rc.Close()
				if err != nil || !bytes.Equal(got, payload) {
					errs <- fmt.Errorf("worker %d body mismatch: %q err=%w", id, got, err)
					return
				}
				if err := b.Delete(ctx, key); err != nil {
					errs <- fmt.Errorf("worker %d Delete: %w", id, err)
				}
			}(i)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Error(err)
		}
	})

	t.Run("ListPaginationDelimiterAndStartAfter", func(t *testing.T) {
		b := newTestBucket(t, client)
		keys := []string{
			"a/1.txt",
			"a/2.txt",
			"b space+plus.txt",
			"c/sub/1.txt",
			"c/sub/2.txt",
			"d&e.txt",
			"e/file.bin",
		}
		t.Cleanup(func() {
			_, _ = b.DeleteMany(ctx, keys, nil)
			_ = client.DeleteBucket(ctx, b.Name())
		})

		for _, k := range keys {
			if _, err := b.PutBytes(ctx, k, []byte(k), nil); err != nil {
				t.Fatalf("PutBytes(%q): %v", k, err)
			}
		}

		var got []string
		for entry, err := range b.List(ctx, &pail.ListOptions{PageSize: 2}) {
			if err != nil {
				t.Fatalf("List: %v", err)
			}
			if entry.IsPrefix {
				t.Fatalf("unexpected prefix: %+v", entry)
			}
			got = append(got, entry.Key)
		}
		if !slices.Equal(got, keys) {
			t.Fatalf("List = %v, want %v", got, keys)
		}

		var dirs []string
		for entry, err := range b.List(ctx, &pail.ListOptions{Delimiter: "/"}) {
			if err != nil {
				t.Fatalf("List delimiter: %v", err)
			}
			if entry.IsPrefix {
				dirs = append(dirs, "DIR:"+entry.Key)
			} else {
				dirs = append(dirs, "OBJ:"+entry.Key)
			}
		}
		wantDirs := []string{"DIR:a/", "OBJ:b space+plus.txt", "DIR:c/", "OBJ:d&e.txt", "DIR:e/"}
		if !slices.Equal(dirs, wantDirs) {
			t.Fatalf("List delimiter = %v, want %v", dirs, wantDirs)
		}

		var sliced []string
		for entry, err := range b.List(ctx, &pail.ListOptions{StartAfter: "a/2.txt", Limit: 2}) {
			if err != nil {
				t.Fatalf("List StartAfter+Limit: %v", err)
			}
			sliced = append(sliced, entry.Key)
		}
		wantSliced := []string{"b space+plus.txt", "c/sub/1.txt"}
		if !slices.Equal(sliced, wantSliced) {
			t.Fatalf("List StartAfter+Limit = %v, want %v", sliced, wantSliced)
		}

		count := 0
		for _, err := range b.List(ctx, &pail.ListOptions{PageSize: 2}) {
			if err != nil {
				t.Fatalf("List early break: %v", err)
			}
			count++
			if count == 3 {
				break
			}
		}
		if count != 3 {
			t.Fatalf("early break count = %d, want 3", count)
		}
	})

	t.Run("CopyAndMove", func(t *testing.T) {
		b := newTestBucket(t, client)
		other := newTestBucket(t, client)
		t.Cleanup(func() {
			_, _ = b.DeleteMany(ctx, []string{"src/space + key.bin", "dst/copied.bin", "dst/replaced.bin", "dst/moved.bin"}, nil)
			_ = other.Delete(ctx, "cross-bucket.bin")
			_ = client.DeleteBucket(ctx, b.Name())
			_ = client.DeleteBucket(ctx, other.Name())
		})

		srcKey := "src/space + key.bin"
		payload := []byte("copy-and-move-content")
		if _, err := b.PutBytes(ctx, srcKey, payload, &pail.PutOptions{
			ContentType: "application/octet-stream",
			Metadata:    map[string]string{"owner": "oci"},
		}); err != nil {
			t.Fatalf("PutBytes: %v", err)
		}

		if _, err := b.Copy(ctx, srcKey, "dst/copied.bin", nil); err != nil {
			t.Fatalf("Copy preserve: %v", err)
		}
		st, err := b.Stat(ctx, "dst/copied.bin")
		if err != nil {
			t.Fatalf("Stat copied: %v", err)
		}
		if st.Size != int64(len(payload)) || st.Metadata["owner"] != "oci" {
			t.Fatalf("copied stat = %+v", st)
		}

		if _, err := b.Copy(ctx, srcKey, "dst/replaced.bin", &pail.CopyOptions{
			ReplaceMetadata: true,
			ContentType:     "text/plain",
			Metadata:        map[string]string{"rev": "2"},
		}); err != nil {
			t.Fatalf("Copy replace: %v", err)
		}
		st, err = b.Stat(ctx, "dst/replaced.bin")
		if err != nil {
			t.Fatalf("Stat replaced: %v", err)
		}
		if st.ContentType != "text/plain" || st.Metadata["rev"] != "2" || st.Metadata["owner"] != "" {
			t.Fatalf("replaced stat = %+v", st)
		}

		if _, err := b.Move(ctx, "dst/replaced.bin", "dst/moved.bin", nil); err != nil {
			t.Fatalf("Move: %v", err)
		}
		if _, err := b.Stat(ctx, "dst/replaced.bin"); !errors.Is(err, pail.ErrNotFound) {
			t.Fatalf("source after Move: got %v, want ErrNotFound", err)
		}
		rc, err := b.Get(ctx, "dst/moved.bin", nil)
		if err != nil {
			t.Fatalf("Get moved: %v", err)
		}
		got, _ := io.ReadAll(rc)
		_ = rc.Close()
		if !bytes.Equal(got, payload) {
			t.Fatalf("moved body = %q, want %q", got, payload)
		}

		if _, err := other.Copy(ctx, srcKey, "cross-bucket.bin", &pail.CopyOptions{
			SourceBucket: b.Name(),
		}); err != nil {
			t.Fatalf("cross-bucket Copy: %v", err)
		}
		rc, err = other.Get(ctx, "cross-bucket.bin", nil)
		if err != nil {
			t.Fatalf("Get cross-bucket: %v", err)
		}
		got, _ = io.ReadAll(rc)
		_ = rc.Close()
		if !bytes.Equal(got, payload) {
			t.Fatalf("cross-bucket body = %q", got)
		}
	})

	t.Run("DeleteMany", func(t *testing.T) {
		b := newTestBucket(t, client)
		keys := make([]string, 15)
		for i := range keys {
			keys[i] = fmt.Sprintf("batch/item-%02d&x.txt", i)
		}
		t.Cleanup(func() {
			_, _ = b.DeleteMany(ctx, keys, nil)
			_ = client.DeleteBucket(ctx, b.Name())
		})

		for _, k := range keys {
			if _, err := b.PutBytes(ctx, k, []byte(k), nil); err != nil {
				t.Fatalf("PutBytes(%q): %v", k, err)
			}
		}

		toDelete := append(slices.Clone(keys), "batch/never-existed.txt")
		delErrs, err := b.DeleteMany(ctx, toDelete, nil)
		if err != nil {
			t.Fatalf("DeleteMany: %v", err)
		}
		if len(delErrs) != 0 {
			t.Fatalf("unexpected DeleteMany errors: %+v", delErrs)
		}

		for entry, err := range b.List(ctx, nil) {
			t.Fatalf("expected empty bucket after DeleteMany, found %+v (err=%v)", entry, err)
		}
	})

	t.Run("ObjectWriterFastPathAndMultipart", func(t *testing.T) {
		b := newTestBucket(t, client)
		t.Cleanup(func() {
			_, _ = b.DeleteMany(ctx, []string{"writer/small.bin", "writer/multi-12m.bin", "writer/put-stream-11m.bin"}, nil)
			_ = client.DeleteBucket(ctx, b.Name())
		})

		wSmall, err := b.OpenWriter(ctx, "writer/small.bin", &pail.WriterOptions{
			ContentType: "application/octet-stream",
			Metadata:    map[string]string{"path": "fast"},
		})
		if err != nil {
			t.Fatalf("OpenWriter small: %v", err)
		}
		defer func() { _ = wSmall.Cancel() }()
		if _, err := wSmall.Write([]byte("small-writer-data")); err != nil {
			t.Fatalf("Write small: %v", err)
		}
		infoSmall, err := wSmall.Commit()
		if err != nil {
			t.Fatalf("Commit small: %v", err)
		}
		if infoSmall.Size != int64(len("small-writer-data")) {
			t.Fatalf("small Size = %d", infoSmall.Size)
		}
		if err := wSmall.Cancel(); err != nil {
			t.Fatalf("Cancel after Commit: %v", err)
		}

		// Real 12 MiB concurrent multipart upload (5 MiB + 5 MiB + 2 MiB).
		big := make([]byte, 12<<20)
		if _, err := rand.Read(big); err != nil {
			t.Fatal(err)
		}
		wantSum := sha256.Sum256(big)

		w, err := b.OpenWriter(ctx, "writer/multi-12m.bin", &pail.WriterOptions{
			PartSize:    pail.MinPartSize,
			Concurrency: 3,
			ContentType: "application/vnd.oci.image.layer.v1.tar+gzip",
			Metadata:    map[string]string{"algo": "sha256"},
		})
		if err != nil {
			t.Fatalf("OpenWriter 12MiB: %v", err)
		}
		defer func() { _ = w.Cancel() }()

		if _, err := io.Copy(w, bytes.NewReader(big)); err != nil {
			t.Fatalf("io.Copy 12MiB: %v", err)
		}
		if w.Size() != int64(len(big)) {
			t.Fatalf("Size() = %d, want %d", w.Size(), len(big))
		}
		info, err := w.Commit()
		if err != nil {
			t.Fatalf("Commit 12MiB: %v", err)
		}
		if info.Size != int64(len(big)) || info.ETag == "" {
			t.Fatalf("multipart info = %+v", info)
		}

		st, err := b.Stat(ctx, "writer/multi-12m.bin")
		if err != nil {
			t.Fatalf("Stat 12MiB: %v", err)
		}
		if st.Size != int64(len(big)) || st.Metadata["algo"] != "sha256" || st.ContentType != "application/vnd.oci.image.layer.v1.tar+gzip" {
			t.Fatalf("Stat 12MiB = %+v", st)
		}

		rc, err := b.Get(ctx, "writer/multi-12m.bin", nil)
		if err != nil {
			t.Fatalf("Get 12MiB: %v", err)
		}
		h := sha256.New()
		n, err := io.Copy(h, rc)
		_ = rc.Close()
		if err != nil || n != int64(len(big)) || !bytes.Equal(h.Sum(nil), wantSum[:]) {
			t.Fatalf("12MiB round-trip mismatch: n=%d err=%v", n, err)
		}

		streamData := big[:11<<20]
		streamSum := sha256.Sum256(streamData)
		if _, err := b.Put(ctx, "writer/put-stream-11m.bin", io.NopCloser(bytes.NewReader(streamData)), &pail.PutOptions{
			PartSize:    pail.MinPartSize,
			Concurrency: 2,
		}); err != nil {
			t.Fatalf("Put unknown-size 11MiB: %v", err)
		}
		rc, err = b.Get(ctx, "writer/put-stream-11m.bin", nil)
		if err != nil {
			t.Fatalf("Get 11MiB: %v", err)
		}
		h.Reset()
		n, err = io.Copy(h, rc)
		_ = rc.Close()
		if err != nil || n != int64(len(streamData)) || !bytes.Equal(h.Sum(nil), streamSum[:]) {
			t.Fatalf("11MiB stream round-trip mismatch: n=%d err=%v", n, err)
		}
	})

	t.Run("ComposeAndSourceIfMatch", func(t *testing.T) {
		b := newTestBucket(t, client)
		t.Cleanup(func() {
			for u, err := range b.ListUploads(ctx, nil) {
				if err == nil {
					_ = b.AbortUpload(ctx, u.Key, u.UploadID)
				}
			}
			_, _ = b.DeleteMany(ctx, []string{"chunks/part1", "chunks/part2", "composed/single", "composed/multi"}, nil)
			_ = client.DeleteBucket(ctx, b.Name())
		})

		part1 := make([]byte, pail.MinPartSize)
		part2 := make([]byte, 32<<10)
		if _, err := rand.Read(part1); err != nil {
			t.Fatal(err)
		}
		if _, err := rand.Read(part2); err != nil {
			t.Fatal(err)
		}

		info1, err := b.PutBytes(ctx, "chunks/part1", part1, &pail.PutOptions{ContentType: "application/octet-stream"})
		if err != nil {
			t.Fatalf("PutBytes part1: %v", err)
		}
		info2, err := b.PutBytes(ctx, "chunks/part2", part2, &pail.PutOptions{ContentType: "application/octet-stream"})
		if err != nil {
			t.Fatalf("PutBytes part2: %v", err)
		}

		// Single-source Compose (CopyObject fast path) with SourceIfMatch.
		if _, err := b.Compose(ctx, "composed/single", []pail.ComposeSource{{Key: "chunks/part2", IfMatch: `"0000000000000000"`}}, nil); !errors.Is(err, pail.ErrPreconditionFailed) {
			t.Fatalf("Compose single stale SourceIfMatch: got %v, want ErrPreconditionFailed", err)
		}
		if _, err := b.Compose(ctx, "composed/single", []pail.ComposeSource{{Key: "chunks/part2", IfMatch: info2.ETag}}, &pail.ComposeOptions{
			ContentType: "application/octet-stream",
			IfNoneMatch: "*",
		}); err != nil {
			t.Fatalf("Compose single: %v", err)
		}
		rc, err := b.Get(ctx, "composed/single", nil)
		if err != nil {
			t.Fatalf("Get composed/single: %v", err)
		}
		gotSingle, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil || !bytes.Equal(gotSingle, part2) {
			t.Fatalf("composed/single mismatch: len=%d err=%v", len(gotSingle), err)
		}

		// Multi-source Compose (concurrent UploadPartCopy) with SourceIfMatch.
		if _, err := b.Compose(ctx, "composed/multi", []pail.ComposeSource{
			{Key: "chunks/part1", IfMatch: info1.ETag},
			{Key: "chunks/part2", IfMatch: `"0000000000000000"`},
		}, &pail.ComposeOptions{Concurrency: 2}); !errors.Is(err, pail.ErrPreconditionFailed) {
			t.Fatalf("Compose multi stale SourceIfMatch: got %v, want ErrPreconditionFailed", err)
		}

		if _, err := b.Compose(ctx, "composed/multi", []pail.ComposeSource{
			{Key: "chunks/part1", IfMatch: info1.ETag},
			{Key: "chunks/part2", IfMatch: info2.ETag},
		}, &pail.ComposeOptions{
			ContentType: "application/octet-stream",
			IfNoneMatch: "*",
			Concurrency: 2,
		}); err != nil {
			t.Fatalf("Compose multi: %v", err)
		}

		wantHash := sha256.New()
		wantHash.Write(part1)
		wantHash.Write(part2)
		wantSum := wantHash.Sum(nil)

		rc, err = b.Get(ctx, "composed/multi", nil)
		if err != nil {
			t.Fatalf("Get composed/multi: %v", err)
		}
		gotHash := sha256.New()
		n, err := io.Copy(gotHash, rc)
		_ = rc.Close()
		if err != nil || n != int64(len(part1)+len(part2)) || !bytes.Equal(gotHash.Sum(nil), wantSum) {
			t.Fatalf("composed/multi round-trip mismatch: n=%d err=%v", n, err)
		}

		// Verify destination IfNoneMatch=* rejects overwriting composed/multi.
		if _, err := b.Compose(ctx, "composed/multi", []pail.ComposeSource{
			{Key: "chunks/part1", IfMatch: info1.ETag},
			{Key: "chunks/part2", IfMatch: info2.ETag},
		}, &pail.ComposeOptions{
			ContentType: "application/octet-stream",
			IfNoneMatch: "*",
		}); !errors.Is(err, pail.ErrPreconditionFailed) {
			t.Fatalf("Compose multi duplicate IfNoneMatch=*: got %v, want ErrPreconditionFailed", err)
		}
	})

	t.Run("ObjectWriterResumeCancelAndContextAbort", func(t *testing.T) {
		b := newTestBucket(t, client)
		t.Cleanup(func() {
			for u, err := range b.ListUploads(ctx, nil) {
				if err == nil {
					_ = b.AbortUpload(ctx, u.Key, u.UploadID)
				}
			}
			_ = b.Delete(ctx, "resumed/blob.bin")
			_ = client.DeleteBucket(ctx, b.Name())
		})

		part1 := make([]byte, pail.MinPartSize)
		part2 := make([]byte, pail.MinPartSize)
		tail := make([]byte, 1<<20)
		_, _ = rand.Read(part1)
		_, _ = rand.Read(part2)
		_, _ = rand.Read(tail)

		w1, err := b.OpenWriter(ctx, "resumed/blob.bin", &pail.WriterOptions{
			PartSize: pail.MinPartSize,
		})
		if err != nil {
			t.Fatalf("OpenWriter: %v", err)
		}
		uploadID := w1.ID()
		if uploadID == "" {
			t.Fatal("expected non-empty UploadID")
		}
		if _, err := w1.Write(part1); err != nil {
			t.Fatalf("Write part1: %v", err)
		}
		if _, err := w1.Write(part2); err != nil {
			t.Fatalf("Write part2: %v", err)
		}
		if err := w1.Close(); err != nil {
			t.Fatalf("Close paused writer: %v", err)
		}

		// Verify ListUploads and ListParts see the in-progress upload.
		var foundUpload bool
		for u, err := range b.ListUploads(ctx, nil) {
			if err != nil {
				t.Fatalf("ListUploads: %v", err)
			}
			if u.Key == "resumed/blob.bin" && u.UploadID == uploadID {
				foundUpload = true
			}
		}
		if !foundUpload {
			t.Fatalf("upload %q not found in ListUploads", uploadID)
		}

		parts, err := b.ListParts(ctx, "resumed/blob.bin", uploadID)
		if err != nil {
			t.Fatalf("ListParts: %v", err)
		}
		if len(parts) != 2 || parts[0].Size != pail.MinPartSize || parts[1].Size != pail.MinPartSize {
			t.Fatalf("unexpected ListParts: %+v", parts)
		}

		w2, err := b.ResumeWriter(ctx, "resumed/blob.bin", uploadID, &pail.WriterOptions{
			PartSize: pail.MinPartSize,
		})
		if err != nil {
			t.Fatalf("ResumeWriter: %v", err)
		}
		defer func() { _ = w2.Cancel() }()
		if w2.Size() != int64(len(part1)+len(part2)) {
			t.Fatalf("resumed Size() = %d, want %d", w2.Size(), len(part1)+len(part2))
		}
		if _, err := w2.Write(tail); err != nil {
			t.Fatalf("Write tail: %v", err)
		}
		info, err := w2.Commit()
		if err != nil {
			t.Fatalf("Commit resumed: %v", err)
		}
		wantTotal := int64(len(part1) + len(part2) + len(tail))
		if info.Size != wantTotal {
			t.Fatalf("resumed info.Size = %d, want %d", info.Size, wantTotal)
		}

		hWant := sha256.New()
		hWant.Write(part1)
		hWant.Write(part2)
		hWant.Write(tail)

		rc, err := b.Get(ctx, "resumed/blob.bin", nil)
		if err != nil {
			t.Fatalf("Get resumed: %v", err)
		}
		hGot := sha256.New()
		n, err := io.Copy(hGot, rc)
		_ = rc.Close()
		if err != nil || n != wantTotal || !bytes.Equal(hGot.Sum(nil), hWant.Sum(nil)) {
			t.Fatalf("resumed blob mismatch: n=%d err=%v", n, err)
		}

		// Context cancellation mid-upload: Cancel() must still abort cleanly via context.WithoutCancel.
		cancelCtx, cancelFn := context.WithCancel(ctx)
		wAbort, err := b.OpenWriter(cancelCtx, "abandoned/blob.bin", &pail.WriterOptions{
			PartSize:       pail.MinPartSize,
			ForceMultipart: true,
		})
		if err != nil {
			t.Fatalf("OpenWriter abort: %v", err)
		}
		abortID := wAbort.ID()
		if _, err := wAbort.Write([]byte("short-tail")); err != nil {
			t.Fatalf("Write short-tail: %v", err)
		}
		if err := wAbort.Close(); !errors.Is(err, pail.ErrPartTooSmall) {
			t.Fatalf("Close with <5MiB: got %v, want ErrPartTooSmall", err)
		}
		cancelFn() // cancel parent context BEFORE calling Cancel()
		if err := wAbort.Cancel(); err != nil {
			t.Fatalf("Cancel after ctx cancel: %v", err)
		}
		if _, err := b.ListParts(ctx, "abandoned/blob.bin", abortID); !errors.Is(err, pail.ErrUploadNotFound) {
			t.Fatalf("ListParts after Cancel: got %v, want ErrUploadNotFound", err)
		}
	})

	t.Run("PresignedURLsAndSecurity", func(t *testing.T) {
		if tgt.accessKey == "" {
			t.Skip("skipping SigV4 presign check on non-SigV4 target")
		}
		b := newTestBucket(t, client)
		key := "presign/space + percent%/hello~world.bin"
		t.Cleanup(func() {
			_ = b.Delete(ctx, key)
			_ = client.DeleteBucket(ctx, b.Name())
		})

		// 1. PresignPut on tricky key with unauthenticated http.Client.
		putURL, err := b.PresignPut(ctx, key, 5*time.Minute, &pail.PresignOptions{
			ContentType: "application/octet-stream",
		})
		if err != nil {
			t.Fatalf("PresignPut: %v", err)
		}
		putReq, err := http.NewRequestWithContext(ctx, http.MethodPut, putURL, strings.NewReader("via-presigned-put"))
		if err != nil {
			t.Fatal(err)
		}
		putReq.Header.Set("Content-Type", "application/octet-stream")
		putResp, err := http.DefaultClient.Do(putReq)
		if err != nil {
			t.Fatalf("HTTP PUT presigned URL: %v", err)
		}
		_ = putResp.Body.Close()
		if putResp.StatusCode != http.StatusOK {
			t.Fatalf("presigned PUT status = %d, want 200", putResp.StatusCode)
		}

		// 2. PresignHead.
		headURL, err := b.PresignHead(ctx, key, 5*time.Minute, nil)
		if err != nil {
			t.Fatalf("PresignHead: %v", err)
		}
		headResp, err := http.Head(headURL)
		if err != nil {
			t.Fatalf("HTTP HEAD presigned URL: %v", err)
		}
		_ = headResp.Body.Close()
		if headResp.StatusCode != http.StatusOK || headResp.ContentLength != int64(len("via-presigned-put")) {
			t.Fatalf("presigned HEAD status=%d len=%d", headResp.StatusCode, headResp.ContentLength)
		}

		// 3. PresignGet with response-content-type override.
		getURL, err := b.PresignGet(ctx, key, 5*time.Minute, &pail.PresignOptions{
			ResponseContentType: "text/plain; charset=utf-8",
		})
		if err != nil {
			t.Fatalf("PresignGet: %v", err)
		}
		getResp, err := http.Get(getURL)
		if err != nil {
			t.Fatalf("HTTP GET presigned URL: %v", err)
		}
		body, _ := io.ReadAll(getResp.Body)
		_ = getResp.Body.Close()
		if getResp.StatusCode != http.StatusOK || string(body) != "via-presigned-put" {
			t.Fatalf("presigned GET status=%d body=%q", getResp.StatusCode, body)
		}
		if ct := getResp.Header.Get("Content-Type"); ct != "text/plain; charset=utf-8" {
			t.Fatalf("presigned GET Content-Type = %q", ct)
		}

		// 4. Tampered presigned URL must be rejected with 403.
		u, err := url.Parse(getURL)
		if err != nil {
			t.Fatal(err)
		}
		q := u.Query()
		q.Set("response-content-type", "application/evil")
		u.RawQuery = q.Encode()
		tamperedResp, err := http.Get(u.String())
		if err != nil {
			t.Fatalf("tampered GET: %v", err)
		}
		_ = tamperedResp.Body.Close()
		if tamperedResp.StatusCode != http.StatusForbidden {
			t.Fatalf("tampered presigned URL status = %d, want 403", tamperedResp.StatusCode)
		}

		// 5. Expired presigned URL (1s TTL) must be rejected with 403 after expiry.
		shortURL, err := b.PresignGet(ctx, key, time.Second, nil)
		if err != nil {
			t.Fatalf("PresignGet 1s: %v", err)
		}
		time.Sleep(2100 * time.Millisecond)
		expResp, err := http.Get(shortURL)
		if err != nil {
			t.Fatalf("expired GET: %v", err)
		}
		_ = expResp.Body.Close()
		if expResp.StatusCode != http.StatusForbidden {
			t.Fatalf("expired presigned URL status = %d, want 403", expResp.StatusCode)
		}
	})

	t.Run("VirtualHostedStyle", func(t *testing.T) {
		if tgt.virtualDomain == "" || tgt.hostPort == "" {
			t.Skip("backend does not expose a local virtual-hosted domain")
		}
		_, port, err := net.SplitHostPort(tgt.hostPort)
		if err != nil {
			t.Fatal(err)
		}
		dialer := &net.Dialer{Timeout: 5 * time.Second}
		vhostTransport := &http.Transport{
			DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
				return dialer.DialContext(ctx, network, tgt.hostPort)
			},
		}
		defer vhostTransport.CloseIdleConnections()

		vhostClient, err := pail.New(&pail.Options{
			Endpoint:  "http://" + net.JoinHostPort(tgt.virtualDomain, port),
			Auth:      tgt.authorizer(),
			PathStyle: false,
			Transport: vhostTransport,
		})
		if err != nil {
			t.Fatal(err)
		}

		b := newTestBucket(t, vhostClient)
		t.Cleanup(func() {
			_ = b.Delete(ctx, "vhost/hello.txt")
			_ = vhostClient.DeleteBucket(ctx, b.Name())
		})

		if _, err := b.PutBytes(ctx, "vhost/hello.txt", []byte("virtual-hosted-ok"), nil); err != nil {
			t.Fatalf("vhost PutBytes: %v", err)
		}
		rc, err := b.Get(ctx, "vhost/hello.txt", nil)
		if err != nil {
			t.Fatalf("vhost Get: %v", err)
		}
		got, _ := io.ReadAll(rc)
		_ = rc.Close()
		if string(got) != "virtual-hosted-ok" {
			t.Fatalf("vhost Get = %q", got)
		}

		// Presigned URL in virtual-hosted mode works through the same vhost transport.
		getURL, err := b.PresignGet(ctx, "vhost/hello.txt", time.Minute, nil)
		if err != nil {
			t.Fatalf("vhost PresignGet: %v", err)
		}
		if !strings.Contains(getURL, b.Name()+"."+tgt.virtualDomain) {
			t.Fatalf("expected virtual-hosted URL, got %q", getURL)
		}
		httpClient := &http.Client{Transport: vhostTransport}
		resp, err := httpClient.Get(getURL)
		if err != nil {
			t.Fatalf("vhost presigned GET: %v", err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || string(body) != "virtual-hosted-ok" {
			t.Fatalf("vhost presigned GET status=%d body=%q", resp.StatusCode, body)
		}
	})
}
