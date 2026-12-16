# pail-go (`package pail`) — Object-Store-Agnostic S3 Client Plan

> **Module:** `github.com/ohseeeye/pail-go` (`package pail`)
> **Status:** Phases 0–5 complete (root `pail` package + `auth` + `internal/s3uri`, verified against `pgsty/silo` and `SeaweedFS`; `ohseeeye/oci/ocis3` migrated and merged in PR #5).

## 1. Problem & Goals

OCI registries (including `ohseeeye/oci` and `ohseeeye/registry`) store blobs and
metadata in S3-compatible object stores: AWS S3, Google Cloud Storage (XML API),
Cloudflare R2, MinIO, SeaweedFS, and local dev servers like `ohseeeye/pail`.

Existing Go SDKs are a poor fit for this job:
- **`aws-sdk-go-v2`** exposes hundreds of AWS-specific operations, requires
  heavy pointer boilerplate (`aws.String`, `aws.Int32`), pulls in a large
  dependency tree, ships AWS-centric defaults that regularly break non-AWS
  providers (e.g., default CRC32 checksums + `aws-chunked` framing), and couples
  authentication tightly to AWS SigV4.
- **`minio-go/v7`** has cleaner value types and automatic multipart/copy, but
  uses a lazy `GetObject` (404s don't surface until `Read()`), channel-based
  listing (goroutine leak hazard), `io.Reader`-only uploads, SigV4/SigV2-only
  credentials, and dozens of external dependencies.

### Design goals

1. **Focused S3 surface**: implement only the ~15 S3 HTTP operations an OCI
   registry and blob store actually need.
2. **Zero third-party runtime dependencies** in the root module (matching
   `ohseeeye/oci` — Go 1.25 standard library only). Optional provider bridges
   (AWS SDK credentials, GCP ADC/OAuth2) can live in tiny separate modules or
   bind through 1-method interfaces.
3. **Pluggable authentication**: swap cleanly between AWS SigV4 (static or
   dynamic STS/IMDS/IRSA credentials), GCS XML API OAuth2 `Bearer` tokens (no
   static HMAC keys needed on GKE/Cloud Run/GCE), Cloudflare R2, MinIO, and
   explicit `NoAuth` for local development (`pail -dev`).
4. **Idiomatic Go 1.25 ergonomics** aligned with `ohseeeye/oci`:
   - Streaming **`ObjectWriter`** modeled after `oci.BlobWriter` (auto-switches
     from single `PutObject` to multipart upload, and supports resume via
     `UploadID`).
   - Eager **`ObjectReader`** modeled after `oci.BlobReader` (`io.ReadCloser` +
     `Info() ObjectInfo`).
   - **`iter.Seq2`** pagination for `List` and `ListUploads` (no paginator
     boilerplate, no channel leaks).
   - Clean sentinel errors (`errors.Is(err, s3sdk.ErrNotFound)`) wrapping a
     structured `*s3sdk.Error`.
   - First-class conditional writes (`If-None-Match`, `If-Match`) for lock-free
     OCI tag updates and blob dedup.

---

## 2. S3 API Audit: What We Actually Need

### 2.1 What `distribution/distribution` (`s3-aws`) calls

In CNCF Distribution's `registry/storage/driver/s3-aws` driver, the
`storagedriver.StorageDriver` interface maps to the following S3 operations:

| `StorageDriver` method | S3 API call(s) used | Notes |
| --- | --- | --- |
| `GetContent`, `Reader(path, offset)` | `GetObject` (with `Range: bytes=offset-`) | Returns `416` when offset >= size; driver checks `Stat` or handles 416. |
| `Stat(path)` | `HeadObject` (plus `ListObjectsV2` for prefix/"dir" check) | `HeadObject` for object metadata; `ListObjectsV2` (`MaxKeys=1`) to simulate directories. |
| `PutContent(path, []byte)` | `PutObject` | Small objects (manifests, links, small blobs). |
| `Writer(path, append)` | `CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`, `AbortMultipartUpload`, `ListParts`, `ListMultipartUploads` | Resumable chunked blob uploads; buffers parts to >= 5 MiB. |
| `Move(src, dst)` | `CopyObject` (or `CreateMultipartUpload` + `UploadPartCopy` + `CompleteMultipartUpload` for > 5 GiB) + `DeleteObject` | S3 has no atomic rename. Used to move staged upload -> final blob path. |
| `Delete(path)` | `DeleteObject`, `ListObjectsV2` + `DeleteObjects` (batch up to 1,000) | Recursive prefix delete + GC sweeps. |
| `List(path)`, `Walk(path, fn)` | `ListObjectsV2` (`Prefix`, `Delimiter`, `StartAfter`, `ContinuationToken`) | Direct children and full tree walks (GC, catalog, upload purge). |
| `URLFor(path, opts)` | Presigned `GetObject` / `HeadObject` | Redirects OCI clients directly to object storage for blob pulls. |

### 2.2 What `ohseeeye/oci` (`ocis3` and registry backends) needs

Mapping `ohseeeye/oci`'s `Registry` interface (`oci/interface.go`):

| `oci.Registry` operation | S3 operation(s) needed |
| --- | --- |
| `GetBlob`, `GetBlobRange`, `GetManifest`, `GetTag` | `GetObject` (full or `Range: bytes=start-end`) |
| `ResolveBlob`, `ResolveManifest`, `ResolveTag` | `HeadObject` |
| `PushBlob` | `PutObject` (small) or multipart upload (large) |
| `PushBlobChunked`, `PushBlobChunkedResume`, `BlobWriter` | `CreateMultipartUpload`, `UploadPart`, `ListParts`, `CompleteMultipartUpload`, `AbortMultipartUpload` |
| `PushManifest` (including `IfMatch` CAS tag updates) | `PutObject` with `If-Match` / `If-None-Match` |
| `MountBlob` (if cross-repo copies are needed) | `CopyObject` (or `UploadPartCopy` > 5 GiB) — or metadata-only if content-addressed |
| `DeleteBlob`, `DeleteManifest`, `DeleteTag`, GC | `DeleteObject`, `DeleteObjects` (batch) |
| `Tags`, `Referrers`, `Repositories`, GC / orphan purge | `ListObjectsV2`, `ListMultipartUploads` |
| `Descriptor.URLs` (direct blob download redirects) | Presigned `GetObject` / `HeadObject` |
| Startup check / test harness setup | `HeadBucket`, `CreateBucket`, `DeleteBucket`, `ListBuckets` |

### 2.3 Final S3 Wire Operation Matrix

| Tier | S3 Operation | HTTP Wire Shape | Purpose |
| --- | --- | --- | --- |
| **Core** | `GetObject` | `GET /{bucket}/{key}` (+ `Range`, `If-Match`, `If-None-Match`) | Stream object bytes & metadata |
| **Core** | `HeadObject` | `HEAD /{bucket}/{key}` | Check existence, size, ETag, metadata |
| **Core** | `PutObject` | `PUT /{bucket}/{key}` (+ `If-Match`, `If-None-Match`) | Single-shot upload (and small `ObjectWriter` fast path) |
| **Core** | `DeleteObject` | `DELETE /{bucket}/{key}` | Delete single object (idempotent on 404) |
| **Core** | `ListObjectsV2` | `GET /{bucket}?list-type=2` | Paginated key + common-prefix listing |
| **Core** | `CreateMultipartUpload` | `POST /{bucket}/{key}?uploads` | Start multipart upload |
| **Core** | `UploadPart` | `PUT /{bucket}/{key}?partNumber=N&uploadId=ID` | Upload 5 MiB–5 GiB part |
| **Core** | `CompleteMultipartUpload` | `POST /{bucket}/{key}?uploadId=ID` (+ `If-Match`, `If-None-Match`) | Finalize multipart upload |
| **Core** | `AbortMultipartUpload` | `DELETE /{bucket}/{key}?uploadId=ID` | Cancel multipart upload & reclaim parts |
| **Core** | `ListParts` | `GET /{bucket}/{key}?uploadId=ID` | Resume an in-progress multipart upload |
| **Core** | `ListMultipartUploads` | `GET /{bucket}?uploads` | Discover / purge stale uploads |
| **Core** | `CopyObject` | `PUT /{bucket}/{key}` + `x-amz-copy-source` | Server-side copy (<= 5 GiB) & `Move` |
| **Core** | Presign `GET`/`HEAD`/`PUT` | Query-signed URL (`X-Amz-Signature` or pluggable) | Redirect URLs (`Descriptor.URLs`) & direct uploads |
| **Extended** | `DeleteObjects` | `POST /{bucket}?delete` (XML body + `Content-MD5`) | Batch delete up to 1,000 keys (with single-delete fallback) |
| **Extended** | `UploadPartCopy` | `PUT /{bucket}/{key}?partNumber=N&uploadId=ID` + `x-amz-copy-source` + `x-amz-copy-source-range` | Server-side copy for objects > 5 GiB |
| **Utility** | `HeadBucket`, `CreateBucket`, `DeleteBucket`, `ListBuckets` | `HEAD/PUT/DELETE /{bucket}`, `GET /` | Health checks & test harnesses (`pail`) |

**Explicitly out of scope:** ACLs, IAM/bucket policies, CORS, lifecycle rules,
object lock/legal hold, tagging, S3 Select, Glacier restore, replication,
website hosting, event notifications, access points, S3 Express Directory
buckets.

---

## 3. How the Official SDKs Look Today

### 3.1 Client Construction & Auth

**`aws-sdk-go-v2`** — heavy config, non-AWS stores require magic checksum flags:
```go
client := awss3.New(awss3.Options{
    Region:                     "us-east-1",
    BaseEndpoint:               aws.String("http://127.0.0.1:9000"),
    UsePathStyle:               true,
    Credentials:                credentials.NewStaticCredentialsProvider(key, secret, ""),
    // Required since aws-sdk-go-v2 2025 defaults broke R2, GCS, MinIO, pail:
    RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
    ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
})
// Note: Cannot natively send `Authorization: Bearer <gcp-oauth2-token>` to GCS XML API
// without hacking Smithy HTTP middleware & disabling SigV4 signing.
```

**`minio-go/v7`** — simpler struct, but SigV4/SigV2 credentials only:
```go
client, err := minio.New("storage.googleapis.com", &minio.Options{
    Creds:  credentials.NewStaticV4(hmacKey, hmacSecret, ""),
    Secure: true,
    Region: "auto",
})
```

### 3.2 Get Object & Byte Range

**`aws-sdk-go-v2`** — eager (good), pointer soup (gross):
```go
out, err := client.GetObject(ctx, &awss3.GetObjectInput{
    Bucket: aws.String(bucket),
    Key:    aws.String(key),
    Range:  aws.String(fmt.Sprintf("bytes=%d-%d", start, end-1)),
})
if err != nil {
    return err // immediate 404/403 check
}
defer out.Body.Close()
size := aws.ToInt64(out.ContentLength)
etag := aws.ToString(out.ETag)
```

**`minio-go/v7`** — clean call, but **lazy** (infamous footgun!):
```go
var opts minio.GetObjectOptions
_ = opts.SetRange(start, end-1)
obj, err := client.GetObject(ctx, bucket, key, opts)
if err != nil {
    return err // only catches local validation errors, NOT 404!
}
defer obj.Close()
// Must call Stat() or Read() before you know if the object even exists:
info, err := obj.Stat()
```

### 3.3 Put / Streaming Upload / Resumable Multipart

**`aws-sdk-go-v2`** — `io.Reader` only; manual multipart is very verbose:
```go
// Single-shot (buffers/requires seekable reader if payload hashing is on):
_, err := client.PutObject(ctx, &awss3.PutObjectInput{
    Bucket:      aws.String(bucket),
    Key:         aws.String(key),
    Body:        r, // io.Reader, NOT io.Writer!
    ContentType: aws.String("application/octet-stream"),
    IfNoneMatch: aws.String("*"),
})

// Resumable multipart requires orchestrating 5 separate pointer-heavy APIs:
create, err := client.CreateMultipartUpload(ctx, &awss3.CreateMultipartUploadInput{
    Bucket: aws.String(bucket), Key: aws.String(key),
})
part, err := client.UploadPart(ctx, &awss3.UploadPartInput{
    Bucket: aws.String(bucket), Key: aws.String(key),
    UploadId: create.UploadId, PartNumber: aws.Int32(1), Body: partReader,
})
_, err = client.CompleteMultipartUpload(ctx, &awss3.CompleteMultipartUploadInput{
    Bucket: aws.String(bucket), Key: aws.String(key), UploadId: create.UploadId,
    MultipartUpload: &types.CompletedMultipartUpload{
        Parts: []types.CompletedPart{{PartNumber: aws.Int32(1), ETag: part.ETag}},
    },
})
```

**`minio-go/v7`** — automatic multipart for `io.Reader`, still no `io.Writer`:
```go
// Pass size=-1 to auto-multipart, but still inverted (takes io.Reader, not io.Writer),
// and cannot pause/resume an upload ID without dropping to minio.Core:
info, err := client.PutObject(ctx, bucket, key, r, -1, minio.PutObjectOptions{
    ContentType: "application/octet-stream",
    PartSize:    8 << 20,
})
```

### 3.4 List Objects (Pagination)

**`aws-sdk-go-v2`** — manual paginator object + double loop + pointer derefs:
```go
p := awss3.NewListObjectsV2Paginator(client, &awss3.ListObjectsV2Input{
    Bucket:    aws.String(bucket),
    Prefix:    aws.String("blobs/"),
    Delimiter: aws.String("/"),
})
for p.HasMorePages() {
    page, err := p.NextPage(ctx)
    if err != nil { return err }
    for _, obj := range page.Contents {
        fmt.Println(aws.ToString(obj.Key), aws.ToInt64(obj.Size))
    }
    for _, cp := range page.CommonPrefixes {
        fmt.Println("dir:", aws.ToString(cp.Prefix))
    }
}
```

**`minio-go/v7`** — channel-based (breaks early => goroutine leaks unless you cancel a derived context!):
```go
listCtx, cancel := context.WithCancel(ctx)
defer cancel()
for obj := range client.ListObjects(listCtx, bucket, minio.ListObjectsOptions{
    Prefix:    "blobs/",
    Recursive: false,
}) {
    if obj.Err != nil { return obj.Err }
    fmt.Println(obj.Key, obj.Size)
}
```

### 3.5 Stat, Copy, Delete, Presign

| Operation | `aws-sdk-go-v2` pain points | `minio-go/v7` pain points |
| --- | --- | --- |
| **Stat** | Pointer fields on `HeadObjectOutput`; `404` requires `errors.As` against `*types.NotFound` (or `*smithyhttp.ResponseError` because `HeadObject` has no XML error body!). | Clean (`StatObject` returns value `ObjectInfo`), though error matching uses `minio.ToErrorResponse(err).Code == "NoSuchKey"`. |
| **Copy** | `CopySource` must be manually URL-escaped (`url.PathEscape(bucket+"/"+key)`); fails silently or errors on > 5 GiB unless you hand-roll `UploadPartCopy`. | Clean (`CopyObject` auto-handles > 5 GiB via `ComposeObject`), but weird `(dst, src)` argument order. |
| **Delete** | `DeleteObjects` requires manually chunking into <= 1,000 keys and checking `out.Errors` even when `err == nil`. | `RemoveObjects` takes a channel of keys and returns a channel of errors. |
| **Presign** | Requires constructing a second `s3.NewPresignClient(client)` wrapper; `s3.WithPresignExpires(...)` functional opt. | Clean `PresignedGetObject(ctx, bucket, key, expiry, reqParams)` — good ergonomics! |

---

## 4. Proposed `s3sdk` API Design

### 4.1 Bucket-Scoped Handle + Thin Client

In an OCI registry, almost all calls target one configured bucket. `Client`
holds transport, endpoint, addressing mode, and auth; `client.Bucket(name)`
returns a cheap, immutable `*Bucket` handle:

```go
client, err := s3sdk.New(&s3sdk.Options{
    Endpoint:  "https://s3.us-east-1.amazonaws.com",
    Auth:      s3sdk.StaticSigV4(accessKey, secretKey, "", "us-east-1"),
    PathStyle: false, // true for MinIO, pail, custom proxies
})
b := client.Bucket("my-registry-blobs")
```

Switching to Google Cloud Storage on GKE/Cloud Run without HMAC keys:
```go
client, err := s3sdk.New(&s3sdk.Options{
    Endpoint: "https://storage.googleapis.com",
    Auth:     s3sdk.Bearer(gcpTokenSource), // any func(ctx) (string, error)
})
```

Switching to Cloudflare R2:
```go
client, err := s3sdk.New(&s3sdk.Options{
    Endpoint: fmt.Sprintf("https://%s.r2.cloudflarestorage.com", accountID),
    Auth:     s3sdk.StaticSigV4(r2Key, r2Secret, "", "auto"),
})
```

Switching to local `pail -dev`:
```go
client, err := s3sdk.New(&s3sdk.Options{
    Endpoint:  "http://127.0.0.1:9000",
    PathStyle: true,
    Auth:      s3sdk.NoAuth(),
})
```

### 4.2 Pluggable Auth Layer (`auth.go`)

Two small, composable interfaces:

```go
// Authorizer authenticates an outbound S3 HTTP request.
// payloadSHA256 is either a lowercase hex SHA-256 of the body or "UNSIGNED-PAYLOAD".
type Authorizer interface {
    Authorize(ctx context.Context, req *http.Request, payloadSHA256 string) error
}

// Presigner is an optional interface implemented by Authorizers that can produce
// self-authenticating time-limited URLs (e.g., SigV4 query signatures or GCS V4 RSA signed URLs).
type Presigner interface {
    Presign(ctx context.Context, req *http.Request, expires time.Duration) (string, error)
}
```

Built-in zero-dependency implementations:
1. **`SigV4`** backed by `CredentialsProvider` (`Credentials(ctx) (Credentials, error)`):
   - `StaticCredentials(accessKey, secretKey, sessionToken)`
   - `EnvCredentials()` (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`)
   - `CredentialsFunc(func(ctx) (Credentials, error))` — 3-line bridge to AWS SDK v2's `cfg.Credentials.Retrieve(ctx)` (IMDS, IRSA, SSO, STS) without `s3sdk` importing AWS SDK!
   - Implements both `Authorizer` and `Presigner`.
2. **`Bearer`** backed by `TokenSource` (`Token(ctx) (string, error)`):
   - Attaches `Authorization: Bearer <token>`.
   - 3-line bridge to `golang.org/x/oauth2.TokenSource` / Google ADC without `s3sdk` importing `x/oauth2`!
   - Works directly against GCS XML API (`https://storage.googleapis.com`).
   - Does not implement `Presigner` (calling `PresignGet` returns `ErrUnsupported` unless wrapped with a custom `Presigner`, e.g., a GCS V4 RSA/IAM `signBlob` presigner).
3. **`NoAuth()`**: explicit no-op authorizer for local dev (`pail -dev`).
4. **Payload hashing policy (`PayloadSigning`)**:
   - `PayloadAuto` (default): empty bodies always use the constant empty-body SHA-256; already-buffered in-memory bodies (`PutBytes`, XML request bodies, and `ObjectWriter` parts) compute SHA-256 via stdlib `crypto/sha256` (~4 ms per 8 MiB part, giving end-to-end integrity and compatibility with strict servers like `pail -require-signed-payload`); unbuffered streaming `io.Reader` bodies use `UNSIGNED-PAYLOAD` to avoid unnecessary buffering.
   - `PayloadUnsigned`: always sends `UNSIGNED-PAYLOAD` for non-empty bodies (`Content-MD5` is still sent on `DeleteObjects`).
   - `PayloadSigned`: always computes SHA-256 (buffering if needed).

### 4.3 Eager `ObjectReader` (like `oci.BlobReader`)

```go
type ObjectReader interface {
    io.ReadCloser
    Info() ObjectInfo
}

r, err := b.Get(ctx, "blobs/sha256/ab/cd...", nil)
if errors.Is(err, s3sdk.ErrNotFound) { ... }
defer r.Close()
fmt.Println(r.Info().Size, r.Info().ETag)
```

Range reads follow `oci.GetBlobRange` semantics cleanly:
```go
// [offset0, offset1): half-open byte range; offset1 < 0 means to EOF.
r, err := b.GetRange(ctx, key, offset0, offset1, nil)
```

### 4.4 Streaming & Resumable `ObjectWriter` (like `oci.BlobWriter`)

This is the centerpiece ergonomic improvement over `aws-sdk-go-v2` and `minio-go`:

```go
type ObjectWriter interface {
    io.Writer
    // Close flushes buffered data if possible and releases local resources
    // WITHOUT aborting a started multipart upload, so it may be resumed via ID().
    io.Closer

    // Size returns the total number of bytes accepted by this writer so far.
    Size() int64

    // ChunkSize returns the multipart part size in bytes (>= 5 MiB).
    ChunkSize() int

    // ID returns the S3 UploadID for resuming this upload with ResumeWriter.
    // Calling ID() ensures a multipart upload has been initiated.
    ID() string

    // Commit finalizes the upload and makes the object visible.
    Commit() (ObjectInfo, error)

    // Cancel aborts the upload and frees remote parts. Idempotent (safe in defer,
    // no-op after a successful Commit).
    Cancel() error
}
```

Usage matches `oci.BlobWriter` almost line-for-line:

```go
w, err := b.OpenWriter(ctx, key, &s3sdk.WriterOptions{
    ContentType: "application/octet-stream",
    PartSize:    8 << 20, // default 8 MiB
    Concurrency: 4,       // optional parallel part uploads
})
if err != nil {
    return err
}
defer w.Cancel()

if _, err := io.Copy(w, src); err != nil {
    return err
}
info, err := w.Commit()
```

#### How `ObjectWriter` works under the hood

1. **Small-object fast path (1 round-trip):**
   - `OpenWriter` allocates a buffer up to `PartSize` (default 8 MiB; minimum 5 MiB per S3 spec).
   - If the caller writes <= `PartSize` bytes and calls `Commit()` without ever requesting `ID()` (and `ForceMultipart` is false), `Commit()` sends a single **`PutObject`** — zero multipart overhead for manifests, configs, and small blobs!
2. **Automatic multipart transition:**
   - Once writes exceed `PartSize` (or `ID()` is called, or `ForceMultipart: true`), the writer calls `CreateMultipartUpload` to obtain an `UploadID`.
   - Each full `PartSize` chunk is uploaded via `UploadPart` (sequentially if `Concurrency <= 1`, or via a bounded worker pool if `Concurrency > 1`), recording `{PartNumber, ETag, Size}`.
   - On `Commit()`, any remaining tail bytes (< `PartSize`) are uploaded as the final part (S3 permits the last part to be any size >= 0 bytes), followed by `CompleteMultipartUpload`.
   - On `Cancel()`, if an `UploadID` was created and not yet committed, sends `AbortMultipartUpload`. Calling `Cancel()` after a successful `Commit()` is a no-op so `defer w.Cancel()` is always safe.
3. **Resuming an upload (`ResumeWriter`):**
   - `b.ResumeWriter(ctx, key, uploadID, opts)` calls `ListParts` to recover all previously uploaded parts (`PartNumber`, `ETag`, `Size`) and sets `Size()` to the sum of uploaded part sizes.
   - Subsequent `Write` calls append starting at `nextPartNumber = lastPart + 1`.
   - **Important S3 constraint (the < 5 MiB pause problem):** S3 rejects `CompleteMultipartUpload` with `EntityTooSmall` if any *non-final* part is smaller than 5 MiB, and S3 does not allow reading back uncommitted parts.
     - Within a single process, `ObjectWriter` buffers until `PartSize` (>= 5 MiB) and flushes full fixed-size parts.
     - Across a `Close()` + `ResumeWriter()` boundary, `Close()` flushes any complete `PartSize` chunks and returns `ErrPartTooSmall` if < 5 MiB of uncommitted tail bytes remain (leaving tiny-chunk cross-process staging to higher layers like `ocis3` if needed, matching how `distribution/distribution` deals with S3's rule).

### 4.5 Convenience `Put` / `PutBytes`

For simple one-shot uploads (manifests, small metadata, or when you already have an `io.Reader` / `[]byte`):
```go
info, err := b.Put(ctx, key, r, &s3sdk.PutOptions{
    ContentType: "application/vnd.oci.image.manifest.v1+json",
    IfMatch:     expectedETag, // CAS tag update
})
info, err := b.PutBytes(ctx, key, data, &s3sdk.PutOptions{IfNoneMatch: "*"})
```
`Put` with known small size (or `PutBytes`) issues `PutObject` directly; `Put` with unknown or large size streams through `OpenWriter`.

### 4.6 `iter.Seq2` Listing (`List`, `ListUploads`)

Matches `oci.Lister.Tags` / `oci.Extension.Repositories` identically:

```go
for entry, err := range b.List(ctx, &s3sdk.ListOptions{
    Prefix:    "v2/myrepo/tags/",
    Delimiter: "/",
}) {
    if err != nil {
        return err
    }
    if entry.IsPrefix {
        fmt.Println("dir:", entry.Key)
    } else {
        fmt.Println("obj:", entry.Key, entry.Size)
    }
}
```
- Uses `ListObjectsV2` with automatic `ContinuationToken` pagination.
- Breaking out of the `for ... range` loop stops fetching immediately — zero goroutines, zero channel leaks.
- `ListUploads(ctx, opts)` returns `iter.Seq2[UploadInfo, error]` for sweeping abandoned multipart uploads.

### 4.7 Copy, Move, Delete, DeleteMany, Presign

```go
// Server-side copy within the bucket (optional CopyOptions.SourceBucket for cross-bucket;
// auto-uses UploadPartCopy when source > 5 GiB)
info, err := b.Copy(ctx, srcKey, dstKey, &s3sdk.CopyOptions{...})

// Convenience Copy + Delete (explicitly documented as non-atomic)
info, err := b.Move(ctx, srcKey, dstKey, nil)

// Single delete (idempotent on 404)
err := b.Delete(ctx, key)

// Batch delete (POST /?delete in 1,000-key chunks, with optional single-DELETE fallback)
errs, err := b.DeleteMany(ctx, keys, nil)

// Presigned URLs (delegates to Auth's Presigner)
u, err := b.PresignGet(ctx, key, 15*time.Minute, nil)
u, err := b.PresignHead(ctx, key, 15*time.Minute, nil)
u, err := b.PresignPut(ctx, key, 15*time.Minute, nil)
```

### 4.8 Error Model (`errors.go`)

Following `oci.WireError`'s `Is()` pattern:
- Sentinel errors: `ErrNotFound`, `ErrBucketNotFound`, `ErrUploadNotFound`, `ErrPreconditionFailed`, `ErrAccessDenied`, `ErrInvalidRange`, `ErrBucketExists`, `ErrBucketNotEmpty`, `ErrPartTooSmall`, `ErrUnsupported`, `ErrNotImplemented`.
- Structured `*Error` parsed from S3 XML error responses (and synthesized from HTTP status codes for `HEAD` responses which have no body):
  - `StatusCode int`
  - `Code string` (e.g., `NoSuchKey`, `NoSuchBucket`, `NoSuchUpload`, `PreconditionFailed`, `AccessDenied`, `InvalidRange`, `SlowDown`)
  - `Message string`
  - `RequestID string`
  - `Is(target error) bool` maps S3 error codes + HTTP statuses to the sentinel errors so callers just write `errors.Is(err, s3sdk.ErrNotFound)`.

---

## 5. Cross-Provider Portability Matrix

| Concern | AWS S3 | GCS XML API | Cloudflare R2 | MinIO | `pail` | `s3sdk` Strategy |
| --- | --- | --- | --- | --- | --- | --- |
| **Auth** | SigV4 (static/STS/IMDS) | OAuth2 `Bearer` OR HMAC SigV4 | SigV4 (`region="auto"`) | SigV4 | SigV4 or `-dev` no-auth | Pluggable `Authorizer` (`SigV4`, `Bearer`, `NoAuth`) |
| **Addressing** | Virtual-hosted (path-style deprecated for new buckets) | Both | Path-style or virtual-hosted | Path-style default | Path-style only | Configurable `PathStyle` bool (default virtual-hosted unless endpoint is IP/localhost or `PathStyle: true`) |
| **Checksums** | Optional CRC32/SHA256; `Content-MD5` on `DeleteObjects` | `Content-MD5` on `DeleteObjects` | Strict against AWS SDK v2 `aws-chunked` trailers | Standard | Rejects `aws-chunked` trailers | Never send `aws-chunked` streaming checksums; send `Content-MD5` on `DeleteObjects`; optional SHA-256 payload signing |
| **Conditional Writes** | `If-None-Match: *`, `If-Match: <etag>` on Put & CompleteMultipart | Supported (plus `x-goog-if-generation-match`) | Supported | Supported | Planned | Pass standard `If-Match` / `If-None-Match` headers; surface `412`/`409` as `ErrPreconditionFailed` |
| **Multipart Min Part** | 5 MiB (except last) | 5 MiB (except last) | 5 MiB (except last; uniform part sizes recommended for R2!) | 5 MiB (except last) | Relaxed in dev | Enforce >= 5 MiB part size and uniform non-final part sizes (satisfies R2's stricter rule too!) |
| **Batch `DeleteObjects`** | Up to 1,000 keys | Supported (XML API) | Supported | Supported | Not yet implemented | `POST /?delete` in batches of 1,000 + `FallbackSingleDelete` option for minimal servers |
| **`UploadPartCopy`** | Supported | Limited / quirks | Supported | Supported | Not yet implemented | Single `CopyObject` for <= 5 GiB; multipart `UploadPartCopy` only when > 5 GiB |
| **Presigned URLs** | SigV4 query params | SigV4 (with HMAC) or V4 RSA (`X-Goog-Signature`) | SigV4 query params | SigV4 query params | Planned | Optional `Presigner` interface on `Authorizer` |

> **Notable provider quirks:**
> - **Cloudflare R2:** requires all non-final parts of a multipart upload to be the *same* size (not just ≥ 5 MiB). Having `ObjectWriter` flush fixed `PartSize` chunks satisfies R2, AWS S3, GCS, and MinIO/Silo simultaneously.
> - **MinIO / `pgsty/silo`:** `ListMultipartUploads` hashes upload paths by full object key, so `Prefix` only matches an exact key (or empty string), not directory prefixes like `"uploads/"`. For portable upload GC sweeps, pass an empty `Prefix` to `ListUploads` and filter client-side.

---

## 6. Phased Implementation Plan

### Phase 0 — Module Stubs & API Review (Done)
- Create `ohseeeye/s3sdk` Go 1.25 module (zero runtime dependencies).
- Stub public interfaces, option structs, sentinel errors, and method signatures (`doc.go`, `auth.go`, `errors.go`, `types.go`, `reader.go`, `writer.go`, `client.go`).
- Lock down naming and open API decisions before implementing wire logic.

### Phase 1 — Core Transport, Auth, and Single-Object CRUD (Done)
- URL builder (path-style & virtual-hosted-style) with strict S3 RFC 3986 URI encoding (preserving `/`, double-encoding in SigV4 canonical URI).
- `SigV4` header signer verified against official AWS SigV4 test suite vectors.
- `Bearer` and `NoAuth` authorizers.
- XML error response parser + `HEAD` status-code error synthesis.
- `Stat`, `Get`, `GetRange`, `Put` (single-shot), `PutBytes`, `Delete`, and bucket helpers (`HeadBucket`, `CreateBucket`, `DeleteBucket`, `ListBuckets`).
- Unit tests with `httptest.Server` + live integration test suite against `ohseeeye/pail`.

### Phase 2 — Listing, Copy/Move, and Batch Delete (Done)
- `List` (`ListObjectsV2`) returning `iter.Seq2[ListEntry, error]` with `Prefix`, `Delimiter`, `StartAfter`, `Limit`, and `ContinuationToken` handling (including URL-encoded key decoding when `encoding-type=url` is used to safely handle control characters / spaces).
- `Copy` (`CopyObject` with properly escaped `x-amz-copy-source`, metadata copy/replace directive) and `Move`.
- `DeleteMany` (`POST /?delete` with `Content-MD5`, 1,000-key chunking, per-key error reporting, and optional single-delete fallback).

### Phase 3 — `ObjectWriter` & Multipart Uploads (Done)
- Low-level multipart wire calls: `CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`, `AbortMultipartUpload`, `ListParts`, `ListMultipartUploads`.
- `ObjectWriter` implementation:
  - Small-object `PutObject` fast path.
  - Lazy transition to multipart on overflow or `ID()`.
  - Bounded concurrent part uploads (`Concurrency`).
  - `ResumeWriter` via `ListParts` (and optional < 5 MiB tail-part overwrite strategy).
  - Idempotent `Cancel()` safe for `defer`.
- `ListUploads` returning `iter.Seq2[UploadInfo, error]`.
- Multipart `UploadPartCopy` path for `Copy` > 5 GiB.

### Phase 4 — Presigning, Role Auth, Retries & Real-Provider Validation (Done)
- `SigV4.Presign` (query-string SigV4 signing) for `PresignGet`, `PresignHead`, `PresignPut`.
- Retries with exponential backoff + jitter for transient errors (`429`, `500`, `503 SlowDown`) on idempotent/replayable requests.
- Integration test matrix (`//go:build integration` in `integration_test.go`, `task test:integration`):
  - Default target: ephemeral `docker.io/pgsty/silo:latest` container (MinIO fork, zero Go test dependencies)
  - Optional targets via `S3_TEST_ENDPOINT`: `ohseeeye/pail`, AWS S3, GCS XML API (both Bearer and HMAC), and Cloudflare R2.

### Phase 5 — `ohseeeye/oci/ocis3` Integration (Done)
- Migrated `ohseeeye/oci/ocis3` onto `pail-go` (`ObjectWriter`, `GetRange`, conditional `PutBytes` for `IfMatch` / `TagHistory`, `DeleteMany`, `List`, and `PresignGet` for `ociserver.Redirecter`), passing the full OCI Distribution Spec 1.1 conformance suite and live MinIO integration tests.

---

## 7. Decisions & Open Questions

### Settled
- **Name:** `github.com/ohseeeye/pail-go` (`package pail`) with standalone `auth` subpackage.
- **Bucket-scoped handle**: `b := client.Bucket("name")` for all object ops, with `b.Copy(ctx, srcKey, dstKey, opts)` defaulting to same-bucket copy (optional `CopyOptions.SourceBucket` if ever needed).
- **Sub-5 MiB pause/resume**: `ObjectWriter` stays strictly S3-native (`Close()` flushes full ≥ 5 MiB parts and returns `ErrPartTooSmall` if smaller remainder is left; cross-process tiny-chunk staging belongs in higher layers like `ocis3` if needed).
- **Payload hashing**: `PayloadAuto` default using stdlib `crypto/sha256` for empty and in-memory payloads (`PutBytes`, XML bodies, buffered `ObjectWriter` parts) and `UNSIGNED-PAYLOAD` for unbuffered streaming readers.
- **Retry defaults**: Built-in light retry (`Options.MaxRetries`, default `3`, `< 0` disables) with exponential backoff + jitter on replayable requests.
