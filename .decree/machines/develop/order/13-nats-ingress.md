---
machine: develop
---
# 13: NATS ingress

## Overview

Systems that already publish to NATS JetStream should be able to trigger decree without an HTTP hop, and without decree ever being handed more than it can take. JetStream already has the semantics needed:

- a durable pull consumer fetches only what it asks for;
- an ack settles a message, `Nak` with a delay redelivers it later, and `Term` drops it for good;
- `InProgress` holds a message past `AckWait`.

Combined with order 12's socket client and per-machine credit gate, a NATS message is acked only once decree owns it (it answered with an `id`), and fetched only when the machine has room.

Prior art:

- JetStream pull consumers and their acknowledgement model;
- the `Nats-Msg-Id` deduplication header;
- the credit-based flow control in decree's `docs/reference/socket.md`, "Using credits".

## Outcome

- **Config.** A top-level `nats:` block (`url`, `creds_env` or `nkey_env`, TLS CA, `name`), and endpoints with a `nats:` source in place of an HTTP `path`:

  ```yaml
  nats:
    url: nats://nats:4222
    creds_env: DECREE_GO_NATS_CREDS
  endpoints:
    - nats:
        stream: ORDERS
        consumer: decree-orders     # durable pull consumer, created if missing
        subject: orders.*.created   # filter subject
        dead_letter: orders.dead    # optional
      action: emit
      emit:
        machine: fulfil
        params:
          region: { from: subject_token, index: 1, pattern: '^[a-z]{2}-[a-z]+$' }
  ```

- **Flow.**
  - Each NATS endpoint has one durable pull consumer, created if it is missing.
  - Each fetch asks for no more messages than the machine's credit gate holds at that moment.
  - Each message is emitted with its body as the message body, and acked when decree answers `{ id }`, `duplicate` included.
  - The consumer's `MaxAckPending` is a safety net, not the control.
- **Idempotency.**
  - `idempotency_key` is `nats:<stream>:<Nats-Msg-Id>` when that header is present, else `nats:<stream>:<stream sequence>`.
  - A `Nats-Msg-Id` that would push the key past 255 bytes, or that holds characters outside printable ASCII, is replaced by its SHA-256 in hex.
  - A redelivery after a lost ack is therefore queued once and acked.
- **Errors.**
  - `-32001`: not acked. decree-go sends `InProgress` while it waits for the credits to rise, and `NakWithDelay` if they have not risen by `AckWait`.
  - `-32602`: published to `dead_letter` if configured, then `Term`ed, logged with decree's message.
  - `-32603`, or the socket down: `Nak` with backoff, and nothing more is fetched until reconnected.
- **Params from subject tokens.** A param taken from a subject token must declare a `pattern`. Config validation rejects one without a pattern, and a token that does not match is treated as `-32602`.
- **Trace context.** `traceparent`/`tracestate` NATS headers become the emit's trace context.
- **Replies.** A `reply` endpoint may take a NATS source with a concrete subject (for example `decree.reply.deploy`). Its payload is `{ "to": "<wait id>", "event": "<option>", "note": "…" }`, and a payload of any other shape is a `-32602`.
  - Validation rejects a reply subject with a wildcard, so each machine's replies have their own subject and their own publish permission.
  - A reply is acked once decree answers `{ id }`.
  - Replies take no idempotency key. On `-32602`, a redelivered message (`NumDelivered > 1`) is `Term`ed and logged at info, because the first delivery most likely landed; a first delivery is logged as an error and goes to `dead_letter` when one is set.
- **The credit gate recovers.** Today, when `credits.watch` fails on a live connection (a timeout, an error), it is logged and never sent again, so every emit is refused until the connection drops. Instead, it is retried with backoff (100 ms, doubling to 5 s) while the connection stays up. Until it succeeds, `/healthz` reports the socket as connected but not ready (unhealthy after `daemon.grace`), for HTTP and NATS alike.
- **Callers send `Idempotency-Key`.** A `503` after a timeout or a dropped connection does not mean nothing was queued. The README's HTTP section says so, and tells callers to send `Idempotency-Key` on every `emit` they might retry.
- **NATS only.** A config with NATS endpoints and no HTTP endpoints is valid. decree-go then serves only `/healthz` (and `/openapi.json` when on) on `listen`, which can stay on localhost for the container's health check.
- **Reload.** A config reload starts consumers for added NATS endpoints, stops those for removed ones, and applies changed params and patterns. A change to the `nats:` connection block applies only on restart, with a warning, as for `listen`.
- **Shutdown.** On SIGTERM, decree-go stops fetching, waits for the emits already sent (up to the 10 s socket timeout), and acks those that got an id. It then exits, and JetStream redelivers anything left unacked.
- **Health and logs.**
  - `/healthz` lists the NATS connection as a dependency.
  - Logs name the endpoint's stream and consumer, never a subject token, header value or body, as SPEC §9 names the route pattern and never the path.
- **Docs.** SPEC.md gains a section on NATS ingress, covering the config, the flow, the error table, and the injection rule for subject tokens. It also states that the NATS account's publish permissions are the only guard on who may send to an ingress or reply subject, and that a reply is often a person's approval. The README shows a permission block that allows one service to publish to one reply subject. `decree-go.schema.json`, the OpenAPI exclusions and SPEC §13 match.

## Constraints

- New dependencies: `github.com/nats-io/nats.go`, and `github.com/nats-io/nats-server/v2` in tests only. Raise the `go` line in `go.mod` only as far as they need.
- Tests never reach the network: they run an in-process `nats-server` with JetStream, and order 12's stub daemon.
- HTTP endpoints behave exactly as after order 12.
- If SPEC.md and this order disagree in a way you cannot settle, write the question to `STOP` in the run directory and end without further changes.
- The gate passes: `gofmt -l .` lists nothing, and `go vet ./...` and `go test -race ./...` pass.
- Print the evidence for each acceptance criterion at the end of your reply.

## Acceptance Criteria

- **Given** a NATS `emit` endpoint and 5 messages on its subject
  **When** the stub daemon answers each with an id
  **Then** 5 emits reach the stub, each with its `idempotency_key`, and all 5 messages are acked

- **Given** a machine with 2 credits, two NATS endpoints feeding it, and 10 messages waiting
  **When** decree-go runs until no credit is left
  **Then** at most 2 emits are in flight at any time, and the rest stay unacked in the stream until a `credits` notification raises the count

- **Given** the stub answering `-32001` once, then an id
  **When** a message is processed
  **Then** it is not acked or termed after the first answer, and it is acked after the second

- **Given** a message the stub answers `-32602`, and `dead_letter` set
  **When** it is processed
  **Then** it is published to the dead-letter subject with its headers, then termed

- **Given** a message the stub answers `-32602`, and no `dead_letter`
  **When** it is processed
  **Then** it is termed, and the log has decree's message

- **Given** a message whose ack is lost, so it is redelivered
  **When** it is processed again
  **Then** the stub receives the same `idempotency_key` twice, and the redelivery is acked

- **Given** a connected stub daemon that answers the first `credits.watch` with `-32603`, then answers normally
  **When** decree-go connects, and an `emit` arrives after the second watch
  **Then** decree-go sends `credits.watch` again without reconnecting, `/healthz` is unhealthy (past the grace) until it succeeds, and the emit is accepted

- **Given** decree-go with 3 emits in flight
  **When** it receives SIGTERM
  **Then** it fetches nothing more, acks the emits that got an id, and exits 0

- **Given** a run waiting in a `reply` state, and a NATS reply endpoint for its machine
  **When** a reply is published, then the same reply is redelivered
  **Then** the first is acked and the run continues; the redelivery is termed and logged at info

- **Given** a param `from: subject_token` with no `pattern`, or a NATS reply endpoint with a wildcard subject
  **When** `decree-go -check` runs
  **Then** it exits 1 and names each error
