# decree-go

decree-go is the HTTP and NATS front door of a [decree](https://github.com/jtmckay/decree) project, and needs decree 0.6.3 or newer. Endpoints defined in one YAML file turn authenticated `POST`s into decree messages, always handed to the running daemon over its socket, `.decree/daemon.sock`, so ids, durable writes, validation of the machine and its typed `params`, idempotency keys, queue bounds and trace context stay decree's. An endpoint can instead reply to a run waiting in a `reply` state, through the socket's `reply`, such as an approval with its own secret, or serve one machine's `state/` folder over `GET`, read-only, such as a lease's status, or answer one run's status. An endpoint can also take its messages from a NATS JetStream consumer, and a `status` or `read` endpoint can answer NATS requests ([below](#nats-ingress)). An agent can do the same through the Model Context Protocol ([below](#mcp)). It runs no work itself: `decree daemon` processes those messages, in a container of its own beside it, or supervised by decree-go when it runs outside Docker. The design, and the source of truth for every behaviour below, is [SPEC.md](SPEC.md).

## Install

decree-go ships as a container image with the `decree` binary it runs:

```sh
docker pull ghcr.io/jtmckay/decree-go:latest
```

Tags: `latest` and `X.Y.Z` / `X.Y` for releases, `main` for the main branch. `linux/amd64` only for now. Running the binary outside Docker is covered under [From source](#from-source).

The project was called decree-go-rest until NATS and MCP front doors joined HTTP. `ghcr.io/jtmckay/decree-go-rest` is no longer published; `ghcr.io/jtmckay/decree-go` replaces it. The rename is a clean break: rename the config to `decree-go.yml` and its `DECREE_GO_REST_*` variables to `DECREE_GO_*` (as `DECREE_GO_LISTEN`), since the old names are not read ([SPEC.md §13](SPEC.md#13-differences-from-existentials-decree-webhook)).

**Upgrading to 0.6.4:** no endpoint is an MCP tool until it sets `mcp: true`, so an agent's existing emit tools disappear until you add it to each endpoint the agent should keep ([MCP](#mcp)). decree 0.6.3 still works, without [what needs 0.6.4](#quick-start).

## Quick start

decree-go needs **decree 0.6.3 or newer**, the first whose daemon serves `.decree/daemon.sock`; the images below ship `v0.6.4`. A status for queued runs, descriptions of params, and stopping when another daemon owns the project need 0.6.4.

[`example/compose.yml`](example/compose.yml) runs the whole path in three containers: `nats` (JetStream, with the stream `DECREE`), `decree` (`decree install && decree daemon`, which runs your machines' scripts) and `decree-go` (HTTP, NATS and MCP, and every run event published to NATS). In a [decree](https://github.com/jtmckay/decree) project (setting one up is covered there), from a checkout of this repository:

```sh
cp -r example/compose.yml example/daemon example/nats /path/to/project/
cp example/.decree/decree-go.compose.yml /path/to/project/.decree/
cp -r example/.decree/machines/notify example/.decree/machines/review /path/to/project/.decree/machines/
cd /path/to/project

printf '%s=%s\n' \
  DECREE_GO_SECRET "$(openssl rand -hex 32)" \
  DECREE_GO_MCP_SECRET "$(openssl rand -hex 32)" > .env
chmod 600 .env
docker compose run --rm --no-deps decree-go -check   # validates the config, the machines and decree
docker compose up -d
```

`decree` and `decree-go` run as one uid/gid (`1000:1000`; set `user:` to your project's owner, `id -u`:`id -g`) and share `.decree/`, a local bind mount: decree-go only connects to the daemon's socket, and mounts nothing else, read-only. Then queue a message over HTTP:

```sh
set -a; . ./.env; set +a
curl -sS -X POST http://127.0.0.1:8801/notify/backup \
  -H "Authorization: Bearer $DECREE_GO_SECRET" \
  --data-binary 'The nightly backup finished.'
# {"id":"20261005T073848.812166Z-734a8f","machine":"notify"}    (202 Accepted)
```

or over NATS, and follow its run, with the [`nats` CLI](https://github.com/nats-io/natscli) (the `nats` container publishes `127.0.0.1:4222`):

```sh
nats sub 'decree.runs.review.>' &                # every event of every review run
nats pub decree.emit.review 'Ship release 1.4?' -H Nats-Msg-Id:release-1.4 \
  -H traceparent:00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01
# decree.runs.review.20261206T150201_123456Z-ab12cd.waiting  {"wait_id":"20261206T150201.123456Z-ab12cd.w1","options":["approve","reject"],…}
nats pub decree.reply.review '{"to": "20261206T150201.123456Z-ab12cd.w1", "event": "approve", "note": "Ship it."}'
# decree.runs.review.20261206T150201_123456Z-ab12cd.run_finished  {"state":"done",…}
nats request decree.status '{"id": "20261206T150201.123456Z-ab12cd"}'
```

`notify` takes one run at a time and lets one message wait (`queue: 1`), and its script takes 30 s: three quick `POST /notify/…` show the third answered `503` with `Retry-After: 1`. Over NATS a full queue holds work back instead: messages stay in the stream, unfetched, until the queue has room. An agent connects to `http://127.0.0.1:8801/mcp` with `DECREE_GO_MCP_SECRET` ([MCP](#mcp)).

### Without Compose

A config in `.decree/decree-go.yml` needs no more than:

```yaml
# yaml-language-server: $schema=https://raw.githubusercontent.com/jtmckay/decree-go/main/decree-go.schema.json
endpoints:
  - path: /notify/{title}
    message:
      machine: notify
      params: { title: '{{title}}', priority: high }
```

From the project directory, a secret, a check, then the service. It sees `.decree/` read-only, and queues messages through the daemon's socket in it, so it runs as the same user as the daemon:

```sh
export DECREE_GO_SECRET=$(openssl rand -hex 32)
IMAGE=ghcr.io/jtmckay/decree-go:latest
MOUNTS="-v $PWD/.decree:/project/.decree:ro"

# validates the config, the machines and decree; exits 0 or 1
docker run --rm --user "$(id -u):$(id -g)" $MOUNTS -e DECREE_GO_SECRET "$IMAGE" -check

# listens on 8801
docker run -d --name decree-go --restart unless-stopped --stop-timeout 15 \
  --user "$(id -u):$(id -g)" $MOUNTS -e DECREE_GO_SECRET \
  -p 127.0.0.1:8801:8801 "$IMAGE"
```

and `decree install && decree daemon` in the project, as the same user, to serve the socket and process what it queues (decree 0.6 installs a project's plugins before the daemon runs), on the host or in a container ([below](#running-it-in-docker)). Until the daemon serves `.decree/daemon.sock`, `POST`s answer `503` with `Retry-After`, and after the first 10 s `/healthz` is unhealthy.

Every key of the config, with its default, is in [SPEC.md §3](SPEC.md#3-configuration-decree-goyml) and in [`decree-go.schema.json`](decree-go.schema.json); [`example/.decree/decree-go.yml`](example/.decree/decree-go.yml) uses most of the HTTP ones, and [`example/.decree/decree-go.compose.yml`](example/.decree/decree-go.compose.yml) adds NATS and MCP. The config is reloaded when it, or the `machine.yml` of a machine it names, changes, without restarting the daemon ([§8](SPEC.md#8-reloading-the-config)).

## Endpoints

Every configured endpoint takes `Authorization: Bearer <secret>`, and has an `action` ([SPEC.md §3](SPEC.md#3-configuration-decree-goyml)). `emit` and `reply` take a `POST`; `read` and `status` take `GET` and `HEAD`:

- **`emit`** (the default) queues a new message with the socket's `emit`, for the config's machine and params, each param converted to the type the machine's `data` gives it (`rounds=2` is the integer 2; `rounds=two` is a 400 naming `rounds`). The body is opaque UTF-8 text and stays the body: over the socket it is never read as frontmatter. It answers **202** with `{"id", "machine"}` once decree owns the message, and 400 when decree rejects it (with decree's message).
- **`reply`** replies to a run waiting in a `reply` state with the socket's `reply`, `to` and `event` from the config (`to` is a wait id, or a run id for its current wait). The body is the optional note, passed unchanged. It answers **202** with `{"id", "to", "event"}`, and 409 with decree's message when the run is not waiting, does not accept the event, or already has a reply.

**`503` and `Retry-After: 1`** mean nothing was queued; try again later: the machine's `queue` is full (decree-go keeps decree's credits for each machine, and answers at once when they are spent, never waiting), or decree is not reachable or did not answer within 10 s. A machine without a `queue` takes at most `limits.max_in_flight` (64) emits in flight.

**A `503` after a timeout or a dropped connection does not mean nothing was queued.** decree may have queued the message before its answer was lost. So send an `Idempotency-Key` on every `emit` you might retry.

**`Idempotency-Key`.** An `emit` request may name itself with an `Idempotency-Key` header (1 to 255 printable ASCII characters): decree-go sends it to decree as `http:<endpoint path>:<key>`, and a repeat within 24 hours queues nothing and answers the first `202` and id. The response echoes the header. So a client that saw no answer, or a `503` after a timeout, sends again safely:

```sh
curl -sS -X POST http://127.0.0.1:8801/notify/backup \
  -H "Authorization: Bearer $DECREE_GO_SECRET" -H 'Idempotency-Key: backup-2026-12-05' \
  --data-binary 'The nightly backup finished.'
```

```yaml
  # Answering a run's question, such as an approval, deserves its own secret.
  - path: /approve/{wait_id}
    action: reply
    secret_env: DECREE_GO_APPROVE_SECRET
    patterns: { wait_id: '[A-Za-z0-9._-]{1,128}' }
    body: optional                  # the note
    reply:
      to: '{{wait_id}}'
      event: approve
```

```sh
curl -sS -X POST "http://127.0.0.1:8801/approve/$WAIT_ID" \
  -H "Authorization: Bearer $DECREE_GO_APPROVE_SECRET" \
  --data-binary 'Looks good.'
```

- **`read`** serves files from one machine's `state/` folder, read-only: it never runs decree and never writes, and nothing outside `.decree/machines/<machine>/state/` can be reached, nor any name starting with `.` ([SPEC.md §14](SPEC.md#14-reading-a-machines-state)). A file comes with a strong `ETag` (its SHA-256), `Last-Modified` and `Cache-Control: no-cache`, so a client that sends `If-None-Match` gets a `304` while nothing changed; `Range` works too. A directory is a JSON listing, `{"path", "items": [{"name", "type", "size", "modified", "href"}]}`, sorted by name, at most 1000 entries. Without path parameters, `GET <path>/<rest>` serves what lies below `read.path`, at any depth.

**Checking a lease over HTTP.** [`decree_lease`](https://github.com/jtmckay/decree) writes each lease's status to `state/status/leases/<id>.json`. The example config serves it, on its own secret:

```yaml
  - path: /leases/by-id/{id}
    action: read                    # GET and HEAD; never runs decree
    secret_env: DECREE_GO_READ_SECRET
    patterns: { id: '[0-9TZ.-]+-[a-f0-9]{6}' }
    read:
      machine: gpu_lease
      path: 'status/leases/{{id}}.json'  # under .decree/machines/gpu_lease/state/
```

so a machine, or a service on another host, checks whether its lease is held with:

```sh
curl -H "Authorization: Bearer $DECREE_GO_READ_SECRET" https://decree.example.com/leases/by-id/<id>
# 200 with the lease's JSON; 404 while there is none
```

A script that polls can keep the `ETag` and send it back as `If-None-Match`, to get a `304` until the status changes.

- **`status`** answers one run's status: the JSON `decree status <id> --format json` prints, passed through unchanged, or a 404 when decree has no such run. A message whose run has not started yet is `"status": "queued"` with its position (with decree 0.6.3, a 404). It is the one request that runs `decree`, read-only, and it needs no daemon:

```yaml
  - path: /runs/{id}
    action: status                  # GET and HEAD; runs `decree status`, read-only
    secret_env: DECREE_GO_READ_SECRET
    patterns: { id: '[0-9]{8}T[0-9]{6}\.[0-9]{6}Z-[0-9a-f]{6}' }
    status: { run: '{{id}}' }
```

```sh
curl -H "Authorization: Bearer $DECREE_GO_READ_SECRET" "http://127.0.0.1:8801/runs/$ID"
# 200 with the run's status and events; 404 for an id with no run
```

Each answers 401, 404, 405, 413 (not `read` or `status`) or 429 as [SPEC.md §4](SPEC.md#4-handling-a-request) describes; `emit` and `reply` answer 503 as above, `read` 500 when reading the state fails, and `status` 500 when `decree status` fails. Every error is JSON, `{"error": "…"}`. A `read` endpoint is file-based, and a `status` endpoint runs `decree` itself: both work with no daemon at all.

Besides the endpoints ([§7](SPEC.md#7-health-and-openapi)):

| Endpoint | Auth | Does |
| --- | --- | --- |
| `GET /healthz` | none | Always served. 200 `{"ok": true, "daemon": {"enabled", "running", "pid", "restarts", "since", "error" (only when it is not restarted)}, "socket": {"path": ".decree/daemon.sock", "connected", "ready", "since", "grace"}, "nats": {"connected", "since"}, "config": {"loaded_at", "error": null}}` (`nats` only with a `nats:` block). 503 with the same body when the daemon is enabled but not running, decree's socket is not connected and ready (its credit watch succeeded), or NATS is not connected, after the start-up grace period (`daemon.grace`, 10 s), or the last config reload failed. Exempt from rate limits. `decree-go -healthcheck` requests it, for container health checks with no curl. |
| `GET /openapi.json` | none | Served only when `DECREE_GO_OPENAPI=true`, since it lists every path; otherwise a 404. An OpenAPI 3.1 document of every HTTP endpoint (NATS endpoints are not in it), described by its action, generated from the loaded config. |

Neither path may be used by a configured endpoint.

## NATS ingress

Systems that already publish to NATS JetStream can trigger decree without an HTTP hop. An endpoint with a `nats:` source in place of `path` is a durable pull consumer (created if missing); each message is emitted through the daemon's socket, with the same credit gate as HTTP, so a message is fetched only when the machine's `queue` has room, and acked only once decree answers with an id ([SPEC.md §15](SPEC.md#15-nats-ingress)):

```yaml
nats:
  url: nats://nats:4222
  creds_env: DECREE_GO_NATS_CREDS   # the .creds file's contents, from the environment
endpoints:
  - nats:
      stream: ORDERS                # must exist
      consumer: decree-orders       # durable pull consumer, created if missing
      subject: orders.*.created     # filter subject
      dead_letter: orders.dead      # optional: where a message decree refuses goes
    message:
      machine: fulfil
      params:
        region: { from: subject_token, index: 1, pattern: '^[a-z]{2}-[a-z]+$' }

  # A run waiting in a reply state, answered over NATS: the payload is
  # {"to": "<wait id>", "event": "approve", "note": "…"}.
  - nats: { stream: REPLIES, consumer: decree-replies, subject: decree.reply.deploy }
    action: reply
```

- **Idempotent.** Each emit's `idempotency_key` is `nats:<stream>:<Nats-Msg-Id>`, or `nats:<stream>:<stream sequence>` without that header, so a redelivery after a lost ack is queued once. Publish with `Nats-Msg-Id` to get JetStream's own deduplication too.
- **What happens to a message.** An id: acked. A full queue (`-32001`): held with `InProgress` until the credits rise, else nakked with a delay. Refused (`-32602`), or a subject token outside its `pattern`: published to `dead_letter` with its headers, if set, then termed, and logged with decree's message. decree unreachable (`-32603`, socket down, no answer): nakked with backoff, and nothing more is fetched until it is back.
- **Subject tokens are input.** A param taken from a token must declare a `pattern`; `-check` rejects one without.
- **Requests.** A `status` or `read` endpoint may take a `nats:` source holding only `subject`, a concrete subject: plain request-reply, no stream or consumer. decree-go serves them as one NATS service, `decree-go`, with a service endpoint each, so `nats micro ls` finds them. A `status` request is `{"id": "<run id>"}` (the id is in the payload, since a run id holds a `.`), and its reply the same JSON as over HTTP; a `read` request is `{"path": "<below read.path>"}` or `{}`, and its reply the file's bytes, with `Content-Type`, `ETag` and `Last-Modified` headers, or the directory's listing. Errors carry the services API's `Nats-Service-Error` and `Nats-Service-Error-Code` headers, with the HTTP code that means the same: `400` (a bad payload or segment), `404` (no such run or file), `413` (a file over the server's `max_payload`), `500`.

```yaml
  - nats: { subject: decree.status }
    action: status
  - nats: { subject: decree.read.leases }
    action: read
    read: { machine: gpu_lease, path: status/leases }
```

```sh
nats request decree.status '{"id": "20261205T060511.812166Z-611573"}'
nats request decree.read.leases '{"path": "a.json"}'
nats micro info decree-go
```

- **NATS only.** A config with only NATS endpoints is valid and needs no bearer secret; decree-go then serves just `/healthz` on `listen`, which can stay on localhost for the container's health check.
- **Reloads** start and stop consumers and apply changed params; a change to the `nats:` block needs a restart. On SIGTERM decree-go stops fetching, acks the emits that got an id, and exits; JetStream redelivers the rest.

**The NATS account is the only guard.** A NATS endpoint takes no bearer secret: whoever may publish to an ingress or reply subject can queue work, or answer a run's question, which is often a person's approval, and whoever may publish to a `status` or `read` subject can read what it answers. So each reply subject is concrete (a wildcard is a config error), and only the service that may answer it should publish there. In the NATS server's config, a user that may publish to one reply subject and nothing else:

```text
authorization {
  users = [
    {
      user: deploy-approver
      password: $DEPLOY_APPROVER_PASSWORD
      permissions: {
        publish: { allow: ["decree.reply.deploy"] }  # this one reply subject
        subscribe: { allow: ["_INBOX.>"] }           # JetStream's publish acks
      }
    }
  ]
}
```

A service that may ask for run status, and nothing else, is granted publish on that one request subject; its replies come back on its own inbox:

```text
      user: run-watcher
      password: $RUN_WATCHER_PASSWORD
      permissions: {
        publish: { allow: ["decree.status"] }  # this one request subject
        subscribe: { allow: ["_INBOX.>"] }       # the replies
      }
```

decree-go's own user then needs to subscribe to `decree.status` (and each other request subject) and to `$SRV.>`, for the service's discovery, and to publish its replies (`allow_responses: true`).

## NATS egress

Besides asking for one run's status (a `status` endpoint, over HTTP or NATS), decree-go can publish every run event to JetStream, so any service can follow runs as they happen ([SPEC.md §16](SPEC.md#16-nats-egress)). It follows the daemon's event stream on its own socket connection, and publishes on its own NATS connection, so a slow NATS never delays HTTP or the NATS endpoints:

```yaml
nats:
  url: nats://nats:4222
  egress:
    project: shop          # required: the KV key of its cursor, and each event's ce-source
    subject_prefix: decree # default
    machines: [fulfil]     # optional; every machine when absent
```

Each event goes to `<subject_prefix>.runs.<machine>.<run>.<type>`, the run id with each `.` written as `_` (`decree.runs.fulfil.20261205T060511_812166Z-611573.run_finished`), with `Nats-Msg-Id` and `ce-id` `<run>:<seq>`, `ce-source` the project, `ce-type` `decree.<type>`, `ce-subject` the run id, `ce-time` the event's `ts`, and the event exactly as decree wrote it as the payload.

decree-go does not create the stream, and will not start without one covering `<subject_prefix>.runs.>`. With the [`nats` CLI](https://github.com/nats-io/natscli):

```sh
nats stream add DECREE_RUNS \
  --subjects 'decree.runs.>' \
  --storage file --retention limits --discard old \
  --max-age 7d --dupe-window 2m \
  --replicas 1 --defaults
```

or, as a stream definition (`nats stream add --config decree-runs.json`):

```json
{
  "name": "DECREE_RUNS",
  "subjects": ["decree.runs.>"],
  "retention": "limits",
  "storage": "file",
  "discard": "old",
  "max_age": 604800000000000,
  "duplicate_window": 120000000000,
  "num_replicas": 1
}
```

- **Restarts lose nothing.** The cursor of the last event JetStream acknowledged is stored in the KV bucket `DECREE_GO_CURSORS` (created if missing) under `project`, at most once a second and on shutdown; on start decree-go subscribes from it, and decree replays the rest.
- **Each event once, within the duplicate window.** A replay repeats events near the cursor, and JetStream drops a repeated `Nats-Msg-Id` within the stream's `duplicate_window` (2 minutes by default). After a longer outage a repeat is stored again, so a consumer that must see each event once dedupes by `ce-id`.
- **Falling behind.** When decree-go falls more than 1024 events behind, decree ends the stream with `events.overflow`, and decree-go subscribes again from its cursor. When pruning removed events before they were published, it logs a warning.
- `nats.egress` takes effect only on restart.

## NATS only

A service that lives on NATS can start work, follow it, answer its question and ask for its status without any HTTP: a config with only NATS endpoints is valid and needs no bearer secret ([SPEC.md §15](SPEC.md#nats-only)). decree-go then serves only `/healthz`, on localhost, for the container's health check.

```yaml
listen: 127.0.0.1:8801   # /healthz only
daemon: { enabled: false }
nats:
  url: nats://nats:4222
  creds_env: DECREE_GO_NATS_CREDS
  egress: { project: shop }
endpoints:
  - nats: { stream: DECREE, consumer: decree-go-review, subject: decree.emit.review }
    message: { machine: review }
  - nats: { stream: DECREE, consumer: decree-go-review-replies, subject: decree.reply.review }
    action: reply
  - nats: { subject: decree.status }
    action: status
```

| Subject | Who publishes | What |
| --- | --- | --- |
| `decree.emit.review` | the service | A message to queue: its data is the body. Set `Nats-Msg-Id` so a retry is queued once. |
| `decree.runs.review.<run>.<type>` | decree-go | Every event of every `review` run, the run id's `.` written as `_`, with `Nats-Msg-Id` and `ce-id` `<run>:<seq>`. |
| `decree.reply.review` | the service | `{"to": "<wait id>", "event": "<option>", "note": "…"}`, answering a waiting run. |
| `decree.status` | the service (a request) | `{"id": "<run id>"}`, answered with `decree status <id> --format json`. |

A stream (`DECREE` here) must cover the emit, reply and egress subjects: `decree.emit.>`, `decree.reply.>` and `decree.runs.>`, as [`example/nats/stream.json`](example/nats/stream.json). Keep request subjects such as `decree.status` outside every stream: a stream stores a request published to its subjects and answers it with its own ack, which the requester takes for the reply.

How a service follows a run and answers its wait:

1. **Subscribe first** to `decree.runs.review.>` (a JetStream consumer of `DECREE` filtered on it, to miss nothing while the service is down), then publish its message to `decree.emit.review` with a `Nats-Msg-Id` of its own, so a retry is queued once.
2. **Know the run by its trace.** Publish the message with a W3C `traceparent` header of a trace id of the service's own (`00-<32 hex>-<16 hex>-01`): it becomes the run's trace, and every event of the run carries it as `trace_id`, with the run id in `ce-subject`. Its events arrive in `seq` order; dedupe by `Nats-Msg-Id` (`<run>:<seq>`), since a restart of decree-go may repeat a few.
3. **Answer its wait.** A `waiting` event (`decree.runs.review.<run>.waiting`) carries the `wait_id` and the `options`. Publish `{"to": "<wait_id>", "event": "approve"}` to `decree.reply.review`; decree refuses a second reply to one wait, and decree-go terms a redelivered one.
4. **See it finish.** `run_finished` (`decree.runs.review.<run>.run_finished`) carries the final `state`. At any time, `nats request decree.status '{"id": "<run>"}'` answers the run's status.

The NATS account's permissions are the only guard ([below](#nats-ingress)): grant publish on `decree.reply.review` only to the service that may approve reviews.

## MCP

An agent without a shell, or without access to the project, can start decree work, follow it, and answer a run that waits for it, over the [Model Context Protocol](https://modelcontextprotocol.io), on decree-go's own HTTP server and behind the same TLS proxy ([SPEC.md §17](SPEC.md#17-mcp)):

```yaml
mcp:
  path: /mcp                       # default
  secret_env: DECREE_GO_MCP_SECRET # default
  reply_machines: [review]         # empty by default: no reply tools
```

- **Tools:** one per HTTP `emit` endpoint offered, named after its path (`/notify/{title}` is `notify__title`), whose input is the endpoint's path parameters (typed from the machine's `data` when a parameter is a param's whole value), `body` and `idempotency_key`; it may do no more than `POST` to the endpoint, and draws from the same credit gate. One per HTTP `read` endpoint offered, read-only: a file as its text, a directory as a listing. Tools are described by the `description` in the machine's `machine.yml`. `run_status { id }`, always. And `reply_<machine> { to, event, note? }`, only for the machines in `reply_machines`.
- **Which endpoints are offered:** each HTTP `emit` or `read` endpoint that sets `mcp: true`; none by default, whatever its `secret_env`. **Anyone holding the MCP secret can use an endpoint that sets `mcp: true`, even one that has its own secret.** **Breaking change** in decree-go 0.6.4: every HTTP `emit` endpoint used to be a tool, so after an upgrade an agent's existing emit tools disappear until you add `mcp: true` to each endpoint it should keep.
- **A tool error says whether to retry:** `"code": -32001` (`"retry": true`) for a full queue or no daemon, `-32602` (`"retry": false`) for arguments or a call decree refused. An emit that times out may have queued the message: call again with the same `idempotency_key`.
- **Resources:** each file in `.decree/attention/` (what waits for a person, and the question it asks) at `decree://attention/<name>`, and each run's status at `decree://runs/<id>`. Subscribe to a run's resource to be told of each of its events, such as its `run_finished`.
- **The reply allowlist is the only guard on approvals.** A `reply` state is often a person's approval, and nothing in decree stops a model from answering it, so `reply_machines` is empty by default. `reply_review` answers only runs of `review`: decree-go checks the run's machine with `decree status` first, and refuses any other run, or an unknown one, with the same message.
- **Auth:** `Authorization: Bearer <secret>` from `secret_env` on every request, checked before the rate budgets, as for an endpoint. The MCP secret reaches the machine of every endpoint offered, so give it its own. OAuth is out of scope.
- The tools follow a config reload, and a connected client is told the list changed; `mcp.path` changes only on restart.

A client configuration, such as Claude Code's `.mcp.json`, with the secret from the environment:

```json
{
  "mcpServers": {
    "decree": {
      "type": "http",
      "url": "https://decree.example.com/mcp",
      "headers": { "Authorization": "Bearer ${DECREE_GO_MCP_SECRET}" }
    }
  }
}
```

## Environment

| Variable | Default | Meaning |
| --- | --- | --- |
| `DECREE_GO_SECRET` | | The default bearer secret, at least 32 characters. Its name is the config's `secret_env`. |
| `DECREE_GO_MCP_SECRET` | | The MCP endpoint's bearer secret, at least 32 characters, when the config has an `mcp:` block. Its name is `mcp.secret_env`. |
| `DECREE_GO_LISTEN` | `0.0.0.0:8801` in the image | Overrides `listen` when set. |
| `DECREE_GO_OPENAPI` | `false` | `true` serves `GET /openapi.json`; `false` does not. Any other value stops decree-go from starting. Read at startup. |

## Security

decree's [SECURITY.md](https://github.com/jtmckay/decree/blob/main/SECURITY.md) applies in full. A message is an instruction to the machines it names, and decree's built-in machines run Claude with your permissions, so **an endpoint secret is as powerful as shell access to whatever those machines do** ([SPEC.md §10](SPEC.md#10-security)).

- **Secrets** come only from the environment and are at least 32 characters. Generate one with `openssl rand -hex 32`. Give an endpoint that reaches a powerful machine its own `secret_env`.
- **Approvals get their own secret.** Answering a run's question, such as an approval, deserves its own secret: give each `action: reply` endpoint its own `secret_env`, as the example config's `/approve/{wait_id}` does, so a caller that may queue messages cannot also approve them.
- **MCP answers approvals only for the machines you list.** `mcp.reply_machines` is empty by default; each `reply_<machine>` tool answers only runs of that machine. The MCP secret reaches the machine of every endpoint offered as a tool (those that set `mcp: true`, one with its own `secret_env` included): give it its own ([SPEC.md §17](SPEC.md#17-mcp)).
- **Listen on localhost:** publish the container's port on `127.0.0.1` (as above), or keep it on a Compose network, and expose the service only through a TLS reverse proxy, such as Caddy; decree-go does no TLS.
- **Path parameters reach decree only as JSON values** of the socket's `emit` params, converted to their data's type, or `reply`'s `to` and `event`: no shell, and restricted by their pattern (rejected, never repaired). A body reaches decree only as the message body, never read as frontmatter; a note only as `reply`'s `note`.
- **No endpoint can choose the machine:** `message.machine` and `read.machine` are fixed in the config, and a placeholder is not allowed there.
- **Read endpoints get their own secret,** since a machine's `state/` can hold anything it writes, as the example's `/leases/by-id/{id}` does with `DECREE_GO_READ_SECRET`. A `read` endpoint reaches only its machine's `state/` folder, after symlinks, never `runs/`, `inbox/`, `scripts/` or `.env`; anything else is a 404.
- **Rate budgets:** authentication comes before either budget, so unauthenticated traffic can exhaust only the failure budget and never locks out a caller holding the right secret.
- **Connect, never write.** decree-go writes nothing into `.decree/` (but its lock, while it supervises the daemon outside Docker): it queues by connecting to the daemon's socket, which decree gives `inbox/`'s owner and group. Run decree-go as `inbox/`'s owner or in its group, the same uid/gid as the daemon.

## Running it in Docker

The image runs `decree-go -config /project/.decree/decree-go.yml`; arguments are added after it, as `-check` above. It needs the project's `.decree/` mounted at `/project/.decree`, read-only: decree-go needs no write access to `inbox/`, only permission to connect to the daemon's socket, `.decree/daemon.sock`, which means running as `inbox/`'s owner or in its group. So run both containers as one uid/gid (`--user`, uid 1000 by default), the owner of the project, and keep `.decree/` on a local volume or bind mount the two share on one host: a Unix socket does not cross a network filesystem. It listens on `0.0.0.0:8801` inside the container, its health check is `-healthcheck`, and it logs JSON lines on stderr.

**The daemon runs in its own container.** The image sets `DECREE_GO_DAEMON=false`: `decree daemon` runs your machines' scripts, which need their own tools and the project read-write, so it does not belong in the container that takes requests. [`example/compose.yml`](example/compose.yml) runs three:

- **`nats`**, built from [`example/nats/`](example/nats): `nats-server` with JetStream, and the stream `DECREE` ([`stream.json`](example/nats/stream.json)), created at start when missing, since decree-go creates none. Its port is on `127.0.0.1` only, and it has no auth: give a production server users with the permissions [above](#nats-ingress).
- **`decree`**, built from [`example/daemon/Dockerfile`](example/daemon/Dockerfile): Ubuntu with decree `v0.6.4` and nothing your scripts need yet, which is yours to fill in. It runs `decree install && decree daemon`, serves the socket, mounts the whole project read-write and publishes no port.
- **`decree-go`**, this image, on [`.decree/decree-go.compose.yml`](example/.decree/decree-go.compose.yml) once `nats` is healthy, with `.decree/` read-only (a `read` endpoint needs nothing more), the secrets from a mode `600` `.env`, and the port on `127.0.0.1`.

`decree` and `decree-go` run as `1000:1000` and share `.decree/`. Copy `compose.yml`, `daemon/` and `nats/` to your project, and [`example/.decree/decree-go.compose.yml`](example/.decree/decree-go.compose.yml) into its `.decree/`, with the example machines in [`example/.decree/machines/`](example/.decree/machines) or your own.

### One container, if you want it

The image keeps the daemon off, because the daemon runs the project's scripts with their own tools and the project read-write. When one container suits you better, build your own image on it, with what your scripts need:

```dockerfile
FROM ghcr.io/jtmckay/decree-go:latest
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends git jq \
    && rm -rf /var/lib/apt/lists/*
USER 1000:1000
ENV DECREE_GO_DAEMON=true
```

and run it with the whole project mounted read-write (run `decree install` in the project once, after a checkout or an upgrade):

```sh
docker run -d --name decree --restart unless-stopped --stop-timeout 30 \
  --user "$(id -u):$(id -g)" -v "$PWD:/project" \
  -e DECREE_GO_SECRET -p 127.0.0.1:8801:8801 my-decree-go
```

decree-go then supervises `decree daemon`, restarting it with back-off, and stops it on SIGTERM ([SPEC.md §5](SPEC.md#5-the-daemon)). **The cost:** the network-facing process now has write access to the whole project, and shares a container with every tool your scripts use, so a flaw in decree-go, or in anything it links, reaches the project's files and those tools, where the two-container layout leaves it able only to connect to the socket and read `.decree/`.

The config's directory is mounted, not the file, so editing `.decree/decree-go.yml` reloads it ([SPEC.md §8](SPEC.md#8-reloading-the-config)).

### Building the image

`docker build -t decree-go .` builds the same image from a checkout. `DECREE_TAG` picks the decree release whose `install.sh` and binary the image installs (default `v0.6.4`) and `VERSION` sets what `-version` prints. [`.github/workflows/docker.yml`](.github/workflows/docker.yml) tests, then publishes on every push to `main` and every `v*` tag; tagging a release is `git tag v1.2.3 && git push origin v1.2.3`.

### From source

Needs Go 1.26 or newer to build, and `decree` 0.6.3 or newer on `PATH` (or at `decree:` in the config) to run: older versions, and a 0.6.3 pre-release, fail `-check` naming the version found and 0.6.3.

```sh
go install github.com/jtmckay/decree-go/cmd/decree-go@latest
decree-go -check && decree-go   # from the project directory; listens on 127.0.0.1:8801
```

## Development

```sh
gofmt -l . && go vet ./... && go test -race ./...
```

Handler tests use a stub `decree` and a stub of its daemon's socket (`internal/decreetest`); the end-to-end tests use the real ones, and are skipped with a note when `decree` (0.6.3 or newer) is not on `PATH`. They build their temp project in decree 0.6's layout: `machines/<name>/machine.yml`, scripts in `machines/<name>/scripts/`. `TestEndToEnd` covers HTTP: a `reply` state answered through an `action: reply` endpoint, typed params, `Idempotency-Key`, a full queue's `503` and that no request runs `decree`. `TestEndToEndNATS` covers HTTP, NATS and MCP together, against the real daemon and an in-process JetStream, with decree-go killed and restarted mid-stream: nothing is lost, nothing runs twice, a full queue holds work back, and a NATS-only deployment starts, follows, answers and asks about a run. Run `go test -race -v -run TestEndToEndNATS ./cmd/decree-go` to see each case in its log.

This repository is built by decree itself: the `develop` machine's order files, in `.decree/machines/develop/order/`, implement SPEC.md one section at a time, with a Go gate (`gofmt`, `go vet`, `go test -race`). `decree daemon` runs them; `decree status` shows what ran.
