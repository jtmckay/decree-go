---
machine: develop
---
# 11: Rename to decree-go

## Overview

decree-go-rest is about to gain NATS and MCP front doors beside HTTP (orders 13–16), so "rest" no longer describes it. The GitHub repository is already `jtmckay/decree-go`. Rename everything else to match, as a clean break: no old name is accepted, as with order 07's rename.

## Outcome

- The Go module is `github.com/jtmckay/decree-go`. The command is `cmd/decree-go`, and the binary is `decree-go`.
- The config file is `decree-go.yml`, and its schema `decree-go.schema.json`, which lives at the repository root and is referenced by its new name.
- Environment variables use the prefix `DECREE_GO_`, for example `DECREE_GO_LISTEN`, `DECREE_GO_DAEMON` and `DECREE_GO_READ_SECRET`. This covers the code, the Dockerfile, the examples and the docs.
- Log fields, metric names, the OpenAPI title, the user agent and the `-version` output say `decree-go`.
- The image is `ghcr.io/jtmckay/decree-go`. CI publishes it under that name, and the image's labels name the new repository.
- **SPEC.md and README.md** use the new names throughout. SPEC.md §13 gains a row for the rename. The README says that `ghcr.io/jtmckay/decree-go-rest` is no longer published, and names the image that replaces it.

## Constraints

- **No other behaviour changes.**
- **No fallback:** an old env var (`DECREE_GO_REST_*`) and an old config file name are not read.
- `TestNoOldName` asserts that the string `decree-go-rest` and the prefix `DECREE_GO_REST_` appear in no tracked file except SPEC.md §13, the README's note, and `.decree/` (whose order files and run history keep the old name).
- Do not rename or move the checkout's own folder.
- If SPEC.md and this order disagree in a way you cannot settle, write the question to `STOP` in the run directory and end without further changes.
- The gate passes: `gofmt -l .` lists nothing, and `go vet ./...` and `go test -race ./...` pass.
- Print the evidence for each acceptance criterion at the end of your reply.

## Acceptance Criteria

- **Given** the repository after this order
  **When** `go build ./cmd/decree-go` runs and the binary is run with `-version`
  **Then** it builds, and the version line starts with `decree-go`

- **Given** `DECREE_GO_REST_LISTEN=127.0.0.1:9999` set and `DECREE_GO_LISTEN` unset
  **When** decree-go starts
  **Then** it listens on its default address, not on `:9999`

- **Given** the tracked files
  **When** `TestNoOldName` runs
  **Then** it passes, and it fails if `decree-go-rest` is added to any other file

- **Given** the Dockerfile and `.github/workflows/docker.yml`
  **When** they are read
  **Then** they build and publish `ghcr.io/jtmckay/decree-go`, with the entrypoint `decree-go -config /project/.decree/decree-go.yml`
