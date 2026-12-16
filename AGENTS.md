# Agent Guidelines

## Pre-Commit Checks

Always run both linting and tests before creating a commit:

```sh
task check
```

When changing wire logic, signing, or multipart behavior, also run the live
`pgsty/silo` conformance suite:

```sh
task test:integration
```

## Module Rules

- Keep the module **standard-library-only** (zero third-party runtime or test dependencies in `go.mod`).
- Keep `auth` free of imports from the root package so authentication and signing remain cleanly layered and reusable standalone.
- Keep `IDEAS.local.md` and `.worktrees/` out of version control.
