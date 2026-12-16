// Package auth provides pluggable, zero-dependency HTTP request
// authentication and presigning for S3-compatible object stores.
//
// Built-in authorizers cover:
//   - AWS Signature Version 4 ([NewSigV4], [StaticSigV4]) with header signing
//     and query-string presigning, backed by static keys, environment variables
//     ([Env]), EC2 IMDSv2 ([IMDS]), ECS Task Roles / EKS Pod Identity
//     ([Container]), EKS IRSA ([WebIdentity]), STS role chaining ([AssumeRole]),
//     or the standard runtime chain ([DefaultAWS]).
//   - OAuth2 Bearer tokens ([Bearer]) including Google Cloud Workload Identity
//     on GKE, Cloud Run, and GCE ([GCEMetadata]) for keyless access to the GCS
//     XML API.
//   - Explicit unauthenticated local development ([NoAuth]).
package auth
