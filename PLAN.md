# Plan: decree-go, with NATS and MCP beside HTTP

This plan is the input for the next round of work in this repository. It is not the spec. The work starts by folding it into `SPEC.md`, the source of truth. Then each step below gets one order file in `.decree/machines/develop/order/`, as orders 01–10 did. Where this plan and `SPEC.md` disagree, this plan is newer.

## Where things stand

- The machine runs decree 0.6.3. This repository's `.decree/` is installed from 0.6.3's plugins (commit `Move this repository's .decree/ to decree 0.6.3`): order files run as their own top-level runs, and `.decree/.gitignore` lists `daemon.sock`. Orders 01–10 are recorded and do not run again.
- decree-go-rest itself still targets 0.6.0. It execs `decree emit` and `decree reply`, answers both with `201` and `path`, and pins `DECREE_TAG=v0.6.0`. Step 12 moves it to 0.6.3.

## Why

decree-go-rest turns authenticated HTTP requests into decree messages by running `decree emit` and `decree reply`, and keeps `decree daemon` running. That shape has three limits:

- **Latency and cost.** Each request starts a `decree` process, which loads and checks every machine before writing one file. The daemon then finds the file only at its next poll (every 2 s by default).
- **No backpressure.** Every `emit` succeeds, so a burst becomes thousands of inbox files, and the caller never learns to slow down. Every failure is exit code 1, so a full disk and a bad param look the same.
- **No way back.** A caller learns how its run went only by polling `GET /runs/{id}`.

NATS (JetStream) should be a first-class way to trigger decree, both in (ingress) and out (egress, the run events), without decree polling or being overwhelmed. The same channel makes HTTP faster and gives it backpressure. MCP can sit on top for agents without a shell.

## What decree 0.6.3 provides

The reference is decree's `docs/reference/socket.md`; the methods are in `schema/v1/openrpc.json`.

- **`.decree/daemon.sock`**: JSON-RPC 2.0, one JSON object per line (UTF-8, `\n`-terminated). One daemon per project owns it, through a flock on `.decree/cache/daemon.lock`. The socket's owner, group and mode follow `inbox/`'s: whoever may write a message may connect, and no one else.
- **`emit`** `{ machine, params?, body?, traceparent?, tracestate?, idempotency_key? }` (or `{ message }`). It runs the same checks as `decree emit`, and the result `{ id }` comes only after the message is fsynced: **an `id` means decree owns the message**. If an `idempotency_key` was used in the last 24 h, nothing is queued and the result is the first message's id with `"duplicate": true`. **Keys are global to the project**, not per machine.
- **`reply`** `{ to, event, note?, traceparent?, tracestate? }` returns `{ id }`; `reply` takes no idempotency key, and decree refuses a second reply to one wait with `-32602`. **`retry`** `{ id, state? }` returns `{ redriven }`.
- **`credits`** and **`credits.watch`** report how many more messages each machine's `queue: <n>` takes, pushed as `credits` notifications when that changes. A machine without `queue` has credits `null`, and the sender bounds itself. **Credits are advice; the bound is the rule**: an `emit` within credits can still be refused.
- **`events.subscribe`** `{ after?, machines? }` streams every run event as `event` notifications `{ cursor, run, machine, event }`; with `after`, it first replays what was missed. **Delivery is at least once**: dedupe by `(run, event.seq)`. A client more than 1024 notifications behind gets `events.overflow { cursor }` and resubscribes from it. The result carries `"truncated": true` when pruning removed runs past the cursor.
- **Errors:**
  - `-32602` invalid: do not resend it unchanged.
  - `-32001` queue full, with `data: { machine, queue }`: keep the message and resend after credits rise.
  - `-32603` internal: nothing was queued; the sender may resend.
  - `data` on the others is decree's message text. **There is no finer code:** decree-go never parses that text.
- **`decree emit`** exits 75 (`EX_TEMPFAIL`) on a full queue. The daemon wakes at once on a socket request; `--interval` is only a backstop.
- **Run ids contain a `.`** (`20261205T060511.812166Z-611573`), and wait ids add another (`….w3`).
- **Supported layout:** `.decree/` on a local disk. The socket path must fit in 108 bytes.

## Principles (decided)

- **Ownership:** the sender owns a message until decree answers with an `id`; after that, decree owns it until its run finishes. decree-go acknowledges at the source (NATS ack, HTTP 202) only after that answer, never before.
- **Never overwhelm the receiver:** decree-go fetches or accepts no more than a machine's credits allow. It treats `-32001` as "keep it and wait", not as a failure.
- **Files stay the record.** decree-go never writes into `.decree/`. It follows runs through the socket, not by reading `runs/`. The exceptions are the existing read-only endpoints and `GET /runs/{id}`, which stay file-based.
- **One config, three front doors.** HTTP, NATS and MCP are kinds of endpoint in one file. They share secrets, limits, tracing, reload and one daemon client.
- **Credits are per machine, so decree-go keeps one count per machine,** shared by every endpoint that feeds it, whatever the front door.
- **Standards over invention:**
  - JSON-RPC 2.0
  - JetStream's own semantics: `Nats-Msg-Id`, `AckWait`, `Nak` with delay, `Term`
  - the IETF `Idempotency-Key` header and `Retry-After`
  - W3C Trace Context
  - CloudEvents for egress headers
  - the official MCP Go SDK
- **No legacy shims.** The rename and the HTTP contract changes are clean breaks. No old names or shapes are accepted, and SPEC.md §13 lists each change.
- **Expected load** is about 1 message a second. Nothing in the design should stop flows far faster than that.
- **No decree core change.** Everything uses 0.6.3's socket as it is. A gap found while building is a question for decree, written to `STOP`, not a workaround here.

## Decisions

1. **The socket is required for writes.** decree-go needs decree ≥ 0.6.3 and a daemon serving `.decree/daemon.sock`. The `exec` path for `emit` and `reply` goes; a fallback would double the paths and hide a missing daemon.
2. **Writes answer `202 Accepted` with `{ id }` and `Location: /runs/{id}`, with no `path`.** The socket does not return a path, and the inbox file it named is renamed once the run is claimed. 202 is the honest status, since the message is queued, not yet run. This replaces today's `201 { id, path }` for both `emit` and `reply`, and is a breaking change.
3. **Status codes for decree's errors keep today's meaning, without parsing text:**
   - `emit`: `-32602` → `400`, as exit 1 is today.
   - `reply`: `-32602` → `409`, as exit 1 is today. A reply's shape is fixed by the config, so a refusal means a stale wait, a second reply, or an event the wait does not offer.
   - `-32001` → `503` with `Retry-After: 1`.
   - `-32603`, or no daemon → `503` with `Retry-After: 1`.
4. **The egress cursor is kept in JetStream KV**, not in a file, so it lives where the events go and survives a container replacement.
5. **Egress subjects are `<prefix>.runs.<machine>.<run>.<type>`, with `.` in the run id written as `_`.** The run id is the only token that can hold a `.`, and `_` never appears in one, so the encoding is reversible. The `ce-subject` header carries the run id unchanged.
6. **MCP comes after NATS**, as step 15.

## The work, in order

Each step is one order file. Each order follows the existing ones' shape (Overview with prior art, Outcome, Constraints, Acceptance Criteria) and the develop machine's conventions.

Tests never reach the network:

- NATS tests run an in-process `nats-server` (`github.com/nats-io/nats-server/v2/server`).
- Unit tests use the stub in `internal/decreetest`, which speaks the socket protocol once step 12 is done.
- The end-to-end test, behind a build tag, runs the real `decree` 0.6.3 on `PATH`.

Orders 01–10 said "the only outside dependency stays `gopkg.in/yaml.v3`". Each order below that adds a module names the module it adds and keeps every other dependency out. The Go version in `go.mod` rises to the newest minimum those modules need, in the first order that adds one.

### 11. Rename to decree-go

- The module becomes `github.com/jtmckay/decree-go`; the binary and image `decree-go`; the config `decree-go.yml` and `decree-go.schema.json`. The env prefix becomes `DECREE_GO_` (for example `DECREE_GO_READ_SECRET`). Log and metric names, README, SPEC, Dockerfile and examples follow.
- There is no fallback to the old names, as with order 07's rename. `TestNoOldName` asserts that the old name appears nowhere except SPEC.md §13 and the README's note.
- The README says the image `ghcr.io/jtmckay/decree-go-rest` is no longer published, and names the new one.
- The GitHub repository is already renamed. Rename the local folder to `decree-go` after this order merges, not during its run; a run should not move its own checkout.

### 12. decree 0.6.3: a socket client, and HTTP through it

- **Version:** validation requires decree 0.6.3 or newer and names the version found. The `Dockerfile`'s `DECREE_TAG`, `example/daemon/Dockerfile` and the docs pin `v0.6.3`. The `decreetest` stub reports `decree 0.6.3`, serves the socket protocol on a temp `.decree/daemon.sock`, and can be told to answer `-32602`, `-32001` or `-32603`.
- **`internal/decree`**, a JSON-RPC 2.0 client for `.decree/daemon.sock`:
  - one connection, line framing, request ids, responses matched by id;
  - notifications dispatched to subscribers;
  - reconnect with backoff, re-issuing `credits.watch` and `events.subscribe` after a reconnect;
  - typed errors for `-32602`, `-32001` (with `machine` and `queue`), `-32603` and "not connected".
- **A credit gate per machine:**
  - fed by one `credits.watch` over every machine an endpoint names;
  - taking one credit per `emit` in flight;
  - a machine with `null` credits bounded by `max_in_flight` (config, default 64);
  - HTTP, NATS and MCP all draw from it.
  - When the gate is empty, an HTTP `emit` answers `503` with `Retry-After` at once rather than waiting.
- **`emit` and `reply` endpoints call the socket** and answer as Decisions 2 and 3 say.
  - The `Idempotency-Key` request header (1–255 printable ASCII, else `400`) becomes `idempotency_key` = `http:<endpoint path>:<key>`, so two endpoints cannot collide. The response echoes the header.
  - A duplicate answers the same `202` as the first request.
  - `traceparent`/`tracestate` pass through as today.
- **Unchanged:** the read endpoints and `GET /runs/{id}` stay file-based and work with no daemon.
- **Health:** `/healthz` reports the socket as a dependency. It is unhealthy when the socket is not connected, after a start-up grace period (default 10 s) so that a supervised daemon can come up without the healthcheck flapping.
- **Containers:** decree-go no longer needs write access to `inbox/`, only permission to connect to the socket. It must run as `inbox/`'s owner or in its group, because the socket's mode follows `inbox/`'s. The least-privilege section and the Compose example say so: one uid/gid for both containers, and `.decree/` on a local volume.
- **Example machines:** the example sets `queue:` on a machine, so the backpressure path is visible.
- **SPEC.md §13** lists the contract changes: 202, `path` removed, `Idempotency-Key`, the 503s.

### 13. NATS ingress

- **Config:** a top-level `nats:` connection block (`url`, `creds_env` or `nkey_env`, TLS CA, `name`), and endpoints with a `nats:` source in place of an HTTP `path`:

  ```yaml
  nats:
    url: nats://nats:4222
    creds_env: DECREE_GO_NATS_CREDS
  endpoints:
    - nats:
        stream: ORDERS
        consumer: decree-orders     # durable pull consumer, created if missing
        subject: orders.*.created   # filter subject
      action: emit
      emit:
        machine: fulfil
        params:
          region: { from: subject_token, index: 1, pattern: '^[a-z]{2}-[a-z]+$' }
  ```

- **Flow:** each endpoint has one durable JetStream **pull** consumer.
  - Each fetch is at most what the machine's credit gate (step 12) holds now, so two endpoints feeding one machine never fetch more than its credits between them.
  - Each message is emitted, then acked on `{ id }` (`duplicate` included).
  - `MaxAckPending` on the consumer is a safety net, not the control.
- **Idempotency:** `idempotency_key` is `nats:<stream>:<Nats-Msg-Id>` when the header is present, else `nats:<stream>:<stream sequence>`. The stream prefix keeps keys from colliding across streams, since decree's keys are project-wide. A `Nats-Msg-Id` that would make the key longer than 255 bytes, or that holds characters outside printable ASCII, is replaced by its SHA-256 in hex. A redelivery after a lost ack then returns the first id, and decree-go acks it.
- **Errors:**
  - `-32001`: do not ack. Send `InProgress` while waiting for credits (within `AckWait`), and `NakWithDelay` if they have not risen by then.
  - `-32602`: `Term`, logged with decree's message. If a dead-letter subject is configured, publish to it first.
  - `-32603` or the socket down: `Nak` with backoff, and stop fetching until reconnected.
- **Subject tokens that fill params must declare a `pattern`**, checked at config load. A token can hold any byte except `.`, `*`, `>` and whitespace, so an unchecked token is an injection surface. The message body is passed on as the message body, opaque as with HTTP.
- **Headers:** `traceparent`/`tracestate` NATS headers become the emit's trace context.
- **Replies:** a `reply` endpoint may take a NATS source, with its own subject per machine (for example `decree.reply.deploy`) and the payload `{ "to": "<wait id>", "event": "<option>", "note": "…" }`.
  - **Never a wildcard reply subject across machines.**
  - The spec says the NATS account's publish permissions are the only guard on who may reply, and the README shows the permission block.
  - Replies take no idempotency key. On a redelivery (`NumDelivered > 1`), a `-32602` most likely means the first delivery landed, so decree-go `Term`s it and logs at info. On a first delivery, a `-32602` is logged as an error.
- **Modules:** `github.com/nats-io/nats.go`, and `github.com/nats-io/nats-server/v2` for tests only.

### 14. NATS egress

- **Config:** `nats.egress: { subject_prefix: decree, project: <name>, machines: [...]? }`. `project` is required; it names the KV key and `ce-source`.
- **Publishing:** decree-go calls `events.subscribe` (with `machines` when set) and publishes each `event` to `<prefix>.runs.<machine>.<run, . → _>.<event type>` (Decision 5) with:
  - `Nats-Msg-Id: <run>:<seq>`, so the stream's duplicate window drops a replayed event. The README advises a window of at least 2 minutes, JetStream's default.
  - CloudEvents headers: `ce-id: <run>:<seq>`, `ce-source: <project>`, `ce-type: decree.<event type>`, `ce-subject: <run>`, `ce-time`, `ce-specversion: 1.0`. The payload is the event line as decree wrote it.
- **The configured stream must already cover `<prefix>.runs.>`.** decree-go does not create streams. It fails at start, naming the subject, if no stream covers it.
- **Cursor:** after JetStream acknowledges a publish, keep that event's `cursor`. Store it in the KV bucket `DECREE_GO_CURSORS` under the key `<project>`, at most once a second and on shutdown; at-least-once delivery makes a slightly stale cursor harmless. On reconnect, call `events.subscribe { after: cursor }`.
- **Overflow and truncation:** on `events.overflow`, resubscribe from its cursor. On `truncated: true`, log a warning that events may be missing because they were pruned before publication.
- **Isolation:** egress never blocks ingress. It uses its own socket connection, its own NATS connection, and its own goroutine.

### 15. MCP

- **Server:** the official MCP Go SDK (`github.com/modelcontextprotocol/go-sdk`) with the Streamable HTTP transport, served by decree-go's HTTP server at a configured path (for example `/mcp`), behind the same TLS proxy.
- **Auth:** a bearer secret per MCP endpoint (`secret_env`) as for other endpoints, with the per-endpoint rate budgets. OAuth is out of scope, as for HTTP, because there are no users.
- **Tools:**
  - Each configured `emit` endpoint becomes a tool. Its input schema comes from the machine's typed `data`, as the OpenAPI generator builds it, and it draws from the same credit gate.
  - `run_status { id }`.
  - **`reply` tools exist only for machines listed under `mcp.reply_machines`, never by default.** A `reply` state is often a person's approval (a deploy, a lease release), and nothing in decree stops a model from answering it, so the allowlist is the only guard.
  - MCP tool calls carry no `Idempotency-Key`. A tool call that times out may queue twice, and the tool's description says so.
- **Resources:** `.decree/attention/` entries (what is waiting, and the question it asks) and run status. Resource subscriptions are fed by `events.subscribe`, so a client hears when a run it started finishes.

### 16. Packaging and end-to-end

- **Compose example:** `nats` (JetStream enabled, with the egress stream), `decree` (`decree install && decree daemon`) and `decree-go`, sharing `.decree/` on a local volume under one uid/gid.
- **End-to-end test** (behind a build tag, like order 06's, against the real decree 0.6.3):
  - Publish to a subject. The run happens, and its events arrive on the egress subject in order, each once after dedupe.
  - Kill decree-go mid-stream. Nothing is lost and nothing runs twice.
  - Fill a machine's `queue`. Ingress stops fetching, and resumes when the queue drains.
- **Release:** the README and SPEC give the release's decree requirement (≥ 0.6.3).

## Out of scope

- Group commit (one fsync per fetched batch): not needed at 1 msg/s, and the protocol already allows adding it later.
- Starting runs from memory: socket messages go through `inbox/` and are claimed in id order, which keeps FIFO with every other writer.
- Watching the filesystem (inotify): files dropped by hand keep the poll.
- A finer error code from decree for "already replied": Decision 3 does without it. If one is wanted later, it is a decree core change, asked for separately.
