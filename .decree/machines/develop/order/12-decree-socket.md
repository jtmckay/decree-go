---
machine: develop
---
# 12: decree 0.6.3, and writes through the daemon's socket

## Overview

Today each `emit` or `reply` request starts a `decree` process. That process loads and checks every machine before writing one file, and the daemon then finds the file only at its next poll. Every failure is exit code 1, so a full disk and a bad param look the same, and nothing tells a caller to slow down.

decree 0.6.3's daemon serves a socket, `.decree/daemon.sock` (decree's `docs/reference/socket.md`; methods in `schema/v1/openrpc.json`):

- **JSON-RPC 2.0, one object per line.** `emit` and `reply` answer `{ id }` only once the message is fsynced, so an `id` means decree owns the message.
- **`idempotency_key`:** a key used in the last 24 h queues nothing and returns the first id with `"duplicate": true`. Keys are global to the project.
- **Credits:** `credits` and `credits.watch` say how many more messages each machine's `queue` takes. A machine with no `queue` has credits `null`.
- **Errors:** `-32602` invalid, `-32001` queue full (`data: { machine, queue }`), `-32603` internal (nothing queued).

Move decree-go to decree 0.6.3, and make every write go through the socket. The same client is the base for the NATS and MCP front doors (orders 13–15).

Prior art:

- the JSON-RPC 2.0 spec;
- MCP's stdio framing;
- credit-based flow control: AMQP prefetch, HTTP/2 `WINDOW_UPDATE`;
- the IETF `Idempotency-Key` header draft and Stripe's idempotent requests;
- `Retry-After` (RFC 9110 §10.2.3).

## Outcome

- **Version.** Validation requires decree 0.6.3 or newer, and names the version found and the version needed. The Dockerfile's `DECREE_TAG` default, `example/daemon/Dockerfile` and the docs pin `v0.6.3`.
- **Typed params.** The socket takes each param as a JSON value of the type the machine's `data` gives it, and converts nothing. So decree-go converts each param's string to that type, as `decree emit --param` does. A value that does not convert is a `400` naming the param, and is never sent. A param the machine does not type is sent as a string.
- **The body stays the body.** Over the socket, a message body is never read as frontmatter, so the empty frontmatter block that SPEC §4 step 6 adds today is no longer sent.
- **Writes go only through the socket.** `emit` and `reply` endpoints never run `decree`. decree-go keeps one connection to `.decree/daemon.sock`, reconnects with backoff when it drops, and renews its credit watch after reconnecting.
- **Credit gate per machine.**
  - decree-go keeps one credit count for each machine an endpoint names, from `credits.watch`.
  - Each `emit` in flight takes one credit.
  - A machine whose credits are `null` is bounded by `max_in_flight` (config, default 64).
  - Every front door draws from this one count, so two endpoints feeding one machine never exceed its credits between them.
- **Responses:**

  | decree's answer | `emit` | `reply` |
  | --- | --- | --- |
  | `{ id }`, or `{ id, duplicate: true }` | `202 { "id", "machine" }`, `Location: /runs/{id}` | `202 { "id", "to", "event" }`, `Location: /runs/{id}` |
  | `-32602` | `400` with decree's message | `409` with decree's message |
  | `-32001`, or the gate at 0 | `503`, `Retry-After: 1` | `503`, `Retry-After: 1` |
  | `-32603`, or not connected | `503`, `Retry-After: 1` | `503`, `Retry-After: 1` |

  - Today's `201` and `path` are gone.
  - An empty gate answers at once; a request never waits for credits.
  - A socket call that has no answer within 10 s (today's emit timeout) is a `503`, and its credit is returned.
- **`Idempotency-Key`.** An `emit` request's `Idempotency-Key` header (1–255 printable ASCII; anything else is a `400`) is sent as `idempotency_key` = `http:<endpoint path>:<key>`. The response echoes the header, and a repeat answers the same `202` and id as the first.
- **Trace context.** `traceparent` and `tracestate` pass through as today.
- **Unchanged:** the `read` endpoints and `GET /runs/{id}` stay file-based and work with no daemon.
- **Health.** `/healthz` lists the socket as a dependency. It is unhealthy while not connected, except during a start-up grace period (default 10 s), so a supervised daemon can come up first.
- **Containers.** decree-go needs no write access to `inbox/`, only permission to connect to the socket, which means running as `inbox/`'s owner or in its group. SPEC §10's least-privilege text, the Dockerfile's comments and `example/compose.yml` say so: one uid/gid for both containers, and `.decree/` on a local volume.
- **Example.** The example project has a machine with `queue:` set, so a full queue and the `503` can be tried.
- **Test double.** `internal/decreetest`'s stub reports `decree 0.6.3` and serves the socket protocol on a temp `.decree/daemon.sock`, and a test can make it answer `-32602`, `-32001`, `-32603`, a duplicate, or a `credits` notification.
- **Docs.** SPEC.md describes all of the above in §2, §3, §4, §5, §7, §10 and §11. §13 gains a row for each contract change: 202, `path` removed, `Idempotency-Key`, the 503s. The README and `decree-go.schema.json` match.

## Constraints

- No new dependency.
- decree-go writes nothing into `.decree/`.
- The response for an endpoint never depends on parsing decree's message text.
- If SPEC.md and decree 0.6.3's socket disagree in a way you cannot settle, write the question to `STOP` in the run directory and end without further changes.
- The gate passes: `gofmt -l .` lists nothing, and `go vet ./...` and `go test -race ./...` pass. The end-to-end test runs, not skipped, with decree 0.6.3 on `PATH`.
- Print the evidence for each acceptance criterion at the end of your reply.

## Acceptance Criteria

- **Given** a running daemon and an `emit` endpoint
  **When** it receives an authenticated POST
  **Then** it answers 202 with `{ "id" }` and `Location: /runs/<id>`, and no `decree` process was started

- **Given** the same request sent twice with `Idempotency-Key: k1`
  **When** both are answered
  **Then** both are 202 with the same id, both echo `Idempotency-Key: k1`, and decree queued one message

- **Given** a machine with `queue: 1` and one message already waiting for it
  **When** an `emit` endpoint for it receives a request
  **Then** it answers 503 with `Retry-After: 1`, and nothing is queued

- **Given** a run waiting in a `reply` state
  **When** a `reply` endpoint answers it, then answers it again
  **Then** the first is 202 and the second is 409 with decree's message

- **Given** no daemon serving the socket
  **When** an `emit` request arrives, `GET /runs/<id>` is asked for, and `/healthz` is checked after the grace period
  **Then** the emit is 503 with `Retry-After`, the run is served from its files, and `/healthz` is unhealthy, naming the socket

- **Given** an `emit` endpoint whose machine types `rounds` as an integer, and a body that starts with `---\nmachine: other\n---`
  **When** it receives `rounds=2`, then `rounds=two`
  **Then** the first reaches decree as the integer 2, with the body unchanged, for the endpoint's machine; the second is a 400 naming `rounds`, and nothing reaches decree

- **Given** decree 0.6.2 on `PATH`
  **When** `decree-go -check` runs
  **Then** it exits 1, naming 0.6.2 and 0.6.3
