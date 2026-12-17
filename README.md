# pail-go

A small, zero-dependency, object-store-agnostic S3 client in Go (`package pail`),
built for OCI registries and blob-oriented workloads across **AWS S3**, **Google
Cloud Storage (XML API)**, **Cloudflare R2**, **MinIO / [`pgsty/silo`](https://github.com/pgsty/silo)**,
**SeaweedFS**, and **[`pail`](https://github.com/ohseeeye/pail)**.

## Install

```sh
go get github.com/ohseeeye/pail-go
```

Requires Go 1.25 or newer.

## Highlights

- **Zero third-party dependencies** — Go 1.25 standard library only.
- **Focused S3 surface** — `Stat`, `Get`, `GetRange`, `Put`, `PutBytes`,
  `OpenWriter` / `ResumeWriter`, `List`, `Copy`, `Compose`, `Move`, `Delete`, `DeleteMany`,
  `ListUploads`, `ListParts`, `AbortUpload`, `PresignGet` / `PresignHead` / `PresignPut`,
  plus bucket CRUD.
- **Pluggable auth (`auth`)**:
  - AWS SigV4 header signing & presigning with stdlib role providers:
    `DefaultAWS` (`Env` → ECS/EKS Pod Identity `Container` → EKS IRSA `WebIdentity` → EC2 `IMDS`),
    plus `AssumeRole` chaining and `Cached`.
  - Keyless GCS XML API via `Bearer(auth.GCEMetadata(nil))` on GKE, Cloud Run, and GCE.
  - Explicit `NoAuth()` for local development (`pail -dev`).
- **Ergonomic Go 1.25 APIs**:
  - Streaming & resumable `ObjectWriter` (modeled after `oci.BlobWriter`) with
    single-`PutObject` fast path, fixed-size multipart parts, and bounded concurrency.
  - Eager `ObjectReader` (404/403 surface immediately on `Get`).
  - `iter.Seq2` pagination for `List` and `ListUploads` (zero leaked goroutines on early `break`).
  - Sentinel errors (`errors.Is(err, pail.ErrNotFound)`) over structured `*pail.Error`.
  - Built-in transient retry with exponential backoff + jitter for replayable requests.

## Quick Start

### AWS S3 (IAM roles / IMDSv2 / IRSA / Pod Identity / Env)

```go
import (
    pail "github.com/ohseeeye/pail-go"
    "github.com/ohseeeye/pail-go/auth"
)

client, err := pail.New(&pail.Options{
    Endpoint: "https://s3.us-east-1.amazonaws.com",
    Auth:     auth.NewSigV4(auth.DefaultAWS("us-east-1"), "us-east-1", nil),
})
b := client.Bucket("my-registry-blobs")
```

### Google Cloud Storage (keyless OAuth2 via Workload Identity)

```go
client, err := pail.New(&pail.Options{
    Endpoint: "https://storage.googleapis.com",
    Auth:     auth.Bearer(auth.GCEMetadata(nil)),
})
b := client.Bucket("my-gcs-bucket")
```

### Cloudflare R2 / MinIO / `pgsty/silo` / SeaweedFS / `pail`

```go
// Cloudflare R2
client, err := pail.New(&pail.Options{
    Endpoint: fmt.Sprintf("https://%s.r2.cloudflarestorage.com", accountID),
    Auth:     auth.StaticSigV4(accessKey, secretKey, "", "auto"),
})

// Local pail -dev
devClient, err := pail.New(&pail.Options{
    Endpoint:  "http://127.0.0.1:9000",
    PathStyle: true,
    Auth:      auth.NoAuth(),
})
```

### Streaming & Resumable Uploads (`ObjectWriter`)

```go
w, err := b.OpenWriter(ctx, "blobs/sha256/deadbeef", &pail.WriterOptions{
    ContentType: "application/octet-stream",
    PartSize:    8 << 20, // default 8 MiB (min 5 MiB)
    Concurrency: 4,
})
if err != nil {
    return err
}
defer func() { _ = w.Cancel() }() // no-op after Commit

if _, err := io.Copy(w, src); err != nil {
    return err
}
info, err := w.Commit()
```

### Paginated Listing (`iter.Seq2`)

```go
for entry, err := range b.List(ctx, &pail.ListOptions{Prefix: "v2/", Delimiter: "/"}) {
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

## Package Layout

- `github.com/ohseeeye/pail-go` (`package pail`) — `Client`, `Bucket`, `ObjectReader`, `ObjectWriter`, object operations, retries, and errors.
- `github.com/ohseeeye/pail-go/auth` (`package auth`) — `Authorizer`, `Presigner`, SigV4 signing/presigning, AWS role/IMDS/IRSA/STS providers, `Bearer`, GCE metadata tokens, and `NoAuth`.

## Testing

Offline unit tests and static checks:

```sh
task check
```

Full `golangci-lint` check (via Docker):

```sh
task lint
```

Live S3 conformance suite (automatically runs ephemeral `docker.io/pgsty/silo:latest`
and `docker.io/chrislusf/seaweedfs:latest` containers and cleans them up on exit):

```sh
task test:integration       # runs both pgsty/silo and SeaweedFS
task test:silo              # pgsty/silo only
task test:seaweedfs         # SeaweedFS only
```

Point the same conformance suite at any other S3 endpoint via environment variables:

```sh
S3_TEST_ENDPOINT=http://127.0.0.1:9000 \
S3_TEST_ACCESS_KEY=local-test \
S3_TEST_SECRET_KEY=secret \
S3_TEST_REGION=us-east-1 \
S3_TEST_PATH_STYLE=true \
go test -tags=integration -race -count=1 -v -run TestS3Conformance ./...
```

For GCS XML API with OAuth2 Bearer tokens, set `S3_TEST_BEARER_TOKEN` instead of access/secret keys.

## Releases & Versioning

Merges to `main` automatically run CI (`lint`, `test`, and `integration` against
both `pgsty/silo` and `SeaweedFS`) and cut a new semver tag (`vX.Y.Z`):

- Default commit bump: **patch**
- Include `(MINOR)` in a commit message for a minor bump
- Include `(MAJOR)` in a commit message for a major bump

See [`plan.md`](./plan.md) for the design background and remaining `ocis3` integration phase.
