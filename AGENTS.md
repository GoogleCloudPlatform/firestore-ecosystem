# AGENTS.md

Guidance for AI coding agents and contributors working in `firestore-ecosystem`.

## Repository Overview

`firestore-ecosystem` is a monorepo of open-source migration tools and operational utilities for [Google Cloud Firestore](https://cloud.google.com/firestore) (including [Firestore with MongoDB compatibility](https://cloud.google.com/firestore/mongodb-compatibility/docs/overview)). Each tool lives in its own isolated directory so users can build from source with minimal dependencies.

## Tool Discovery Catalog

Use this index to find the right tool for a task. When adding a new tool directory, update **both** [README.md](README.md) and this table.

| Problem / Use Case | Tool Directory | Entry Point & Docs |
| :--- | :--- | :--- |
| Bulk backfill (`backfill-only`), decoupled resume-token capture & live change-stream CDC replication (`capture-resume-token`, `cdc-only`), index synchronization, compatibility dry-runs, DLQ replay (`retry-dlq`), or read-only zero-PII MongoDB preflight, workload telemetry, and opt-in Firestore compatibility checking (`firesync assess` across MongoDB 2.6–9.0+) from MongoDB to Firestore with MongoDB compatibility | [`firesync/`](firesync/) | CLI: [`firesync/cmd/firesync/`](firesync/cmd/firesync/)<br>Docs: [`firesync/README.md`](firesync/README.md), [`firesync/docs/USER_GUIDE.md`](firesync/docs/USER_GUIDE.md), [`firesync/docs/ASSESS.md`](firesync/docs/ASSESS.md), [`firesync/docs/README_STATS.md`](firesync/docs/README_STATS.md) |
| Provisioning ephemeral Firestore MongoDB-compatibility databases or local Docker MongoDB topologies (replica set / sharded cluster) for E2E tests | [`test-infra/`](test-infra/) | Go helper: [`test-infra/firestore/`](test-infra/firestore/)<br>Docker Compose: [`test-infra/docker/`](test-infra/docker/) |

## Repository Structure & Module Boundaries

```text
firestore-ecosystem/
├── .github/workflows/     # Path-scoped unit CI and PR title check
├── firesync/              # FireSync Go module (MongoDB -> Firestore migration & CDC)
│   ├── cmd/firesync/      # CLI entrypoint (migration modes + assess subcommand)
│   ├── internal/assess/   # Read-only MongoDB assessment, telemetry collector, compatibility engine, and report store
│   ├── legacy/            # Legacy assess driver wrapper modules (mongo36, mongo26)
│   ├── pkg/               # Core config, db, assess, logger, migration, and telemetry packages
│   ├── docs/              # Production runbook, assessment guide, and telemetry docs
│   └── e2e/               # Isolated Go module + Cloud Build E2E suite (cloudbuild.yaml)
├── test-infra/            # Shared Go & Docker helpers for E2E integration tests
├── AGENTS.md              # Agent instructions and tool discovery catalog
├── CONTRIBUTING.md        # CLA and contributor guidelines
├── LICENSE                # Apache-2.0 license
└── README.md              # User-facing overview and tool index
```

Key architectural rules:
- **Independent Go Modules**: Keep each tool's `go.mod` self-contained. Do **not** create a root `go.mod` or `go.work` committed to the repository.
- **Separate E2E Modules**: Keep live E2E tests in `<tool>/e2e/` with their own `go.mod` (using `replace` directives to `../../test-infra`). This keeps customer-compiled tool binaries free of test-only dependencies and excludes live GCP tests from unauthenticated unit-test runs (`go test ./...` in `<tool>/`).
- **Path-Scoped CI**: Each tool owns a path-filtered GitHub Actions workflow under `.github/workflows/<tool>-ci.yml` (do not restrict `pull_request` to `branches: [main]` so stacked PRs still run CI).

## Build, Test & Verification Commands

Always run formatting, `go vet`, and race-enabled unit tests in every module you touch before opening or updating a PR:

```bash
# FireSync build & unit tests
cd firesync
gofmt -s -w .
go vet ./...
go test -race ./...
go build -o firesync ./cmd/firesync

# Legacy assess driver wrapper modules (MongoDB 3.6-8.0 and 2.6-6.0)
(cd legacy/mongo36 && go vet ./... && go test -race ./...)
(cd legacy/mongo26 && go vet -tags legacy26 ./... && go test -tags legacy26 -race ./...)

# Shared test-infra unit tests
cd ../test-infra
gofmt -s -w .
go vet ./...
go test -race ./...

# Verify FireSync E2E test binary compiles cleanly
cd ../firesync/e2e
gofmt -s -w .
go vet ./...
go test -c -o /dev/null .
```

- **Cloud Build E2E Presubmit**: Live E2E tests against ephemeral Firestore databases run in Google Cloud Build via [`firesync/e2e/cloudbuild.yaml`](firesync/e2e/cloudbuild.yaml). On pull requests touching `firesync/**` or `test-infra/**`, a repository collaborator triggers the suite by commenting `/gcbrun`.

## Pull Request & Commit Conventions (Conventional Commits v1.0.0)

All **PR titles** and **commit messages** MUST follow [Conventional Commits v1.0.0](https://www.conventionalcommits.org/en/v1.0.0/) (enforced in CI by [`.github/workflows/pr-title.yml`](.github/workflows/pr-title.yml)):

```text
<type>[optional scope][!]: <description>

[optional body]

[optional footer(s)]
```

- **Allowed `<type>` values**: `feat`, `fix`, `docs`, `style`, `refactor`, `perf`, `test`, `build`, `ci`, `chore`, `revert`.
- **Scope rules**:
  - **Tool or package changes**: Include the directory name as the scope, e.g.:
    - `feat(firesync): support pre-capturing change stream resume tokens`
    - `fix(test-infra): retry Firestore database deletion on ABORTED`
    - `test(firesync): add sharded cluster E2E migration test`
  - **Repo-wide changes**: Omit the scope, e.g.:
    - `docs: add top-level AGENTS.md and Conventional Commits guide`
    - `ci: post Cloud Build run link on PR when /gcbrun is commented`
- **Breaking changes**: Append `!` after the type/scope (e.g., `feat(firesync)!: remove deprecated flag`) and/or include a `BREAKING CHANGE: <details>` footer.
- **Descriptions**: Use imperative, lowercase-starting descriptions after `: ` with no trailing period. Because PRs squash-merge into `main`, the PR title becomes the permanent commit subject on `main`.
- **Draft PRs & Reviewers**: Always open newly created pull requests in **draft mode** (for example, `gh pr create --draft`) and do not automatically add reviewers. Let the author review the diff, mark the PR ready for review, and assign reviewers manually (`.github/CODEOWNERS` automatically requests code-owner reviews once a PR is marked ready for review).
- **PR Description Structure**: Structure pull request descriptions with `## Summary`, `## Changes`, and `## Verification` sections so reviewers can quickly see why the change is needed, what changed, and how it was tested.

## Security, Licensing & Open-Source Hygiene

- **License Headers**: Include the standard Apache-2.0 copyright header (`Copyright <YYYY> Google LLC`, using the appropriate comment syntax for the file type) on **every** new or modified file whose format supports comments, excluding Markdown documentation, `LICENSE`, `.github/CODEOWNERS`, dependency manifests/lockfiles (`go.mod`, `go.sum`), generated files, and formats without comment syntax (such as JSON). Verify compliance before opening a PR:
  - Keep any shebang (for example, `#!/usr/bin/env bash`) on line 1 above the license header in scripts.
  - In Go files, leave a blank line between the license header and `//go:build` or `package` so `go doc` does not attach the license block as a package comment.

  ```text
  Copyright <YYYY> Google LLC

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
  ```
- **Zero Credential / Payload Leakage**: Tools run in customer environments against sensitive workloads. Never log, cache, or expose raw connection strings containing passwords/tokens, OAuth2 access tokens, or customer document payloads. Always mask credentials before logging URIs.
- **Keyless CI & Transport Security**: Never commit or use static GCP service account keys or long-lived tokens. External service connections must default to TLS 1.2+.
- **Public Repository Scrubbing**: Never include internal corporate shortlinks, internal issue/changelist references, private hostnames, or non-public URLs in code, comments, tests, commit messages, or PR descriptions.
- **Versioning & Releases**: Tools are released from source using tool-scoped Semantic Versioning 2.0.0 tags formatted as `<tool-name>/vMAJOR.MINOR.PATCH` (for example, `firesync/v0.1.0`) for stable releases and `<tool-name>/vMAJOR.MINOR.PATCH-<prerelease>` (for example, `firesync/v0.1.0-rc.1`, published as a GitHub prerelease) for prereleases. Build metadata (`+...`) is disallowed. Do not attach precompiled binaries to GitHub Releases unless explicitly specified.
