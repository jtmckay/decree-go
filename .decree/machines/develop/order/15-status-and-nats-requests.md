---
machine: develop
---
# 15: Run status, and reads over NATS request-reply

## Overview

There is no way to ask decree-go how one run is doing right now. Order 08 removed the built-in `GET /runs/{id}` (SPEC §13), and egress (order 14) only streams events as they happen. A deployment that uses NATS alone also has no way to reach `read` endpoints (SPEC §14), such as a lease's status.

This order adds run status as an endpoint action, `status`, configured like every other endpoint. It also lets `status` and `read` endpoints answer NATS requests as well as HTTP. With orders 13 and 14, NATS alone then covers everything HTTP does: start work, follow it, answer it, ask about it, and read state.

Prior art:

- NATS request-reply, and the NATS services API (`github.com/nats-io/nats.go/micro`), which makes a service discoverable (`$SRV.PING`, `$SRV.INFO`, `$SRV.STATS`) and reports errors in `Nats-Service-Error` and `Nats-Service-Error-Code` headers;
- `decree status <id> --format json`, described by decree's `schema/v1/cli/status.schema.json`.

## Outcome

- **The `status` action.** It returns one run's status: the JSON that `decree status <id> --format json` prints, passed through unchanged. That is the one place decree-go still runs `decree`, read-only.

  ```yaml
  endpoints:
    - path: /runs/{id}
      action: status
      patterns: { id: '[0-9]{8}T[0-9]{6}\.[0-9]{6}Z-[0-9a-f]{6}' }
      status: { run: "{{id}}" }
  ```

  - **Over HTTP:**
    - It answers `GET` and `HEAD`, with `200` and `application/json`.
    - An unknown run is a `404`, spent from the authenticated budget as for `read`.
    - A failure to run `decree` is a `500`, with the reason logged.
    - Any other method is a `405` with `Allow: GET, HEAD`.
  - It needs no daemon.
  - A `status` endpoint takes `secret_env` and `patterns` as the other actions do, and forbids `body`.
- **Requests over NATS.** A `status` or `read` endpoint may take a `nats:` source holding only `subject`. It is plain NATS request-reply, with no stream or consumer:

  ```yaml
    - nats: { subject: decree.runs.get }
      action: status
    - nats: { subject: decree.read.leases }
      action: read
      read: { machine: gpu_lease, path: status/leases }
  ```

  - **Service.** decree-go serves these as one NATS service named `decree-go`, with one service endpoint per configured endpoint, so `nats micro ls` finds them.
  - **Requests.** The request payload is JSON:
    - `status`: `{ "id": "<run id>" }`. The id goes in the payload, not the subject, because a run id contains a `.`.
    - `read`: `{ "path": "<rest>" }`. `path` is optional, and its segments follow SPEC §14's rules.
    - Any other payload is a `400`.
  - **Replies.**
    - `status`: the same JSON as over HTTP.
    - `read`, a file: its bytes, with `Content-Type`, `ETag` and `Last-Modified` headers.
    - `read`, a directory: the SPEC §14 listing.
  - **Errors** use the services API's headers, with the HTTP code that means the same thing:
    - `400`: a bad payload or segment;
    - `404`: no such run or file;
    - `413`: a file larger than the server's `max_payload`;
    - `500`: a failure, with the reason logged.
  - The containment rules of SPEC §14 apply unchanged.
  - Validation:
    - A NATS source with `stream` or `consumer` is rejected on `status` and `read`, and one without them is rejected on `emit` and `reply`.
    - A wildcard subject is rejected.
- **Auth.** Over NATS, the account's publish permissions on each subject are the only guard, as for ingress. SPEC.md says so, and the README shows a permission block that allows one service to request one subject.
- **Reload.** Service endpoints follow a config reload, as consumers do (order 13).
- **Docs.**
  - SPEC.md describes `status` in §3, §4 and §7 (OpenAPI documents HTTP `status` endpoints), and describes NATS requests beside ingress.
  - SPEC §13's row about removed built-ins says `status` restores run status as a configured endpoint.
  - The example config has a `status` endpoint over HTTP and over NATS.
  - `decree-go.schema.json` matches.

## Constraints

- No new dependency: `micro` is part of `github.com/nats-io/nats.go`.
- decree-go writes nothing into `.decree/`.
- `emit`, `reply` and `read` endpoints behave exactly as after order 14, apart from `read` gaining a NATS source.
- Tests use an in-process `nats-server`, `httptest` and temp directories. `status` tests use order 12's stub `decree`, extended to answer `status <id> --format json` and to fail for an unknown id.
- If SPEC.md and this order disagree in a way you cannot settle, write the question to `STOP` in the run directory and end without further changes.
- The gate passes: `gofmt -l .` lists nothing, and `go vet ./...` and `go test -race ./...` pass.
- Print the evidence for each acceptance criterion at the end of your reply.

## Acceptance Criteria

- **Given** a `status` endpoint `/runs/{id}` and a run that exists
  **When** it is requested with the secret, and then for an id with no run
  **Then** the first is 200 with `decree status <id> --format json`'s output unchanged, and the second is 404

- **Given** a NATS `status` endpoint on `decree.runs.get`
  **When** a request `{ "id": "<run id>" }` is sent, then `{ "id": "<unknown>" }`, then `not json`
  **Then** the replies are the run's status, an error with code 404, and an error with code 400

- **Given** a NATS `read` endpoint over `status/leases`, holding `a.json`
  **When** requests `{}`, `{ "path": "a.json" }` and `{ "path": "../x" }` are sent
  **Then** the replies are the listing, the file's bytes with `Content-Type: application/json`, and an error with code 400

- **Given** decree-go with NATS `status` and `read` endpoints
  **When** `$SRV.INFO.decree-go` is requested
  **Then** it lists one service endpoint for each

- **Given** a `status` endpoint with a `body` key, a NATS `read` endpoint with a `stream`, or a NATS `status` endpoint with a wildcard subject
  **When** `decree-go -check` runs
  **Then** it exits 1 and names each error
