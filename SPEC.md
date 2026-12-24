# decree-go: specification

decree-go is the HTTP front door of a [decree](https://github.com/jtmckay/decree) project, and needs decree 0.6.3 or newer, the first whose daemon serves its socket:

- endpoints, defined in one YAML file, turn authenticated `POST`s into decree messages, handed to the running daemon over its socket, `.decree/daemon.sock`;
- an endpoint can instead reply to a run waiting in a `reply` state, such as for an approval, through the socket's `reply`;
- an endpoint can serve files from one machine's `state/` folder over `GET`, read-only ([§14](#14-reading-a-machines-state));
- an endpoint can answer one run's status over `GET`: what `decree status <id> --format json` prints, unchanged ([§4](#4-handling-a-request));
- an endpoint can instead take its messages from a NATS JetStream durable pull consumer, and emit or reply each through the same socket and credit gate, and a `status` or `read` endpoint can answer NATS requests ([§15](#15-nats-ingress));
- it can publish every run event the daemon's socket streams to NATS JetStream, as CloudEvents, so any service can follow how its runs went ([§16](#16-nats-egress));
- it can serve the Model Context Protocol on its HTTP server, so an agent starts work with a tool per `emit` endpoint you offer, reads a machine's state with one per `read` endpoint you offer, follows a run by subscribing to its resource, and answers a waiting run of the machines it is allowed ([§17](#17-mcp));
- it keeps `decree daemon` running, so those messages are processed.

It runs no work itself. decree runs the work.

It succeeds the `decree-webhook` service in [jtmckay/existential](https://github.com/jtmckay/existential/tree/main/services/automation/webhook) (`services/automation/webhook`), which did the same for decree 0.4. Every behaviour that service settled for a reason is kept. What changed is listed in [Differences from existential's decree-webhook](#differences-from-existentials-decree-webhook).

This file is the source of truth while the service is built. The `develop` machine's order files, in `.decree/machines/develop/order/` (migrations 01–08 were in `.decree/migrations/` under decree 0.5), implement it, one section at a time. An order that finds this spec ambiguous stops and asks (the `STOP` file) rather than guessing.

## 1. Goals and non-goals

**Goals:**

- Endpoints are configuration, not code. Adding one means editing `decree-go.yml`; there is no route table in the code.
- **Every message is written by decree:** decree-go hands each to the running daemon over its socket (`emit`, or `reply` for a reply), which checks and writes it through the same function as `decree emit` and `decree reply`, so ids, durable writes, validation of the machine and its typed `params`, idempotency keys, queue bounds and trace context are decree's, not reimplemented.
- **Least privilege in a container:** decree-go can only queue messages, by connecting to the daemon's socket, and read what a `read` endpoint serves, with `.decree/` read-only; `decree daemon` runs beside it, with the tools and access its scripts need. Outside a container, decree-go can supervise the daemon itself, as one process to run.
- **Back-pressure, not loss:** a machine's bounded queue and decree's credits ([§4](#4-handling-a-request)) refuse a request at once with a `503` and `Retry-After`, rather than letting work pile up; an `id` in a `202` means decree owns the message.
- **Safe to expose behind a TLS reverse proxy:** per-endpoint bearer secrets, request limits, rate budgets that unauthenticated traffic cannot exhaust for real callers.
- **Standard, discoverable:** an OpenAPI 3.1 document generated from the config, JSON responses, W3C Trace Context passed through to the run.

**Non-goals:**

- No parsing of request bodies (they are opaque text, as before).
- No dashboard.
- No database.
- No TLS (terminate it in Caddy or similar).
- No users, sessions or OAuth.
- No running scripts.

## 2. Architecture

```text
client --POST /notify/backup--> decree-go --.decree/daemon.sock--> decree daemon
                                    |       {"method":"emit",          |  writes .decree/inbox/<id>.md, fsyncs it,
                                    |        "params":{"machine":      |  answers {"id"}, and runs machine `notify`
                                    |        "notify","params":{...}}} |  at once
                                    |                                  |
                                    +--- supervises (outside Docker) --+
```

decree-go is one static Go binary (Go 1.26 or newer, which `github.com/nats-io/nats.go` needs; `net/http` path patterns came in 1.22). Its dependencies outside the standard library are `gopkg.in/yaml.v3` and, for NATS ingress, requests and egress ([§15](#15-nats-ingress), [§16](#16-nats-egress)), `github.com/nats-io/nats.go` (with its `nkeys`, and its `micro` services API); for MCP ([§17](#17-mcp)), `github.com/modelcontextprotocol/go-sdk`, with tool arguments validated by `github.com/santhosh-tekuri/jsonschema/v6`; tests also run an in-process `github.com/nats-io/nats-server/v2`. It needs `decree` 0.6.3 or newer (found on `PATH` or at `decree:` in the config): validation runs it ([§3](#3-configuration-decree-goyml) step 7), a `status` endpoint runs `decree status <id> --format json`, read-only ([§4](#4-handling-a-request)), as do MCP's `run_status`, run resources and `reply_<machine>` check ([§17](#17-mcp)), and, when `daemon.enabled`, decree-go supervises `decree daemon` ([§5](#5-the-daemon)). No other request runs `decree`.

**The socket.** A running daemon serves `.decree/daemon.sock` (decree's `docs/reference/socket.md`; methods in its `schema/v1/openrpc.json`): JSON-RPC 2.0, one JSON object per line. decree-go keeps one connection to it for every write. When the connection drops, or the daemon is not there yet, it reconnects with backoff (100 ms, doubling to 5 s at most), and after each reconnect it renews its credit watch (`credits.watch` for every machine an `emit` endpoint names, HTTP or NATS, [§4](#4-handling-a-request)); a reload that names other machines renews it at once. A `credits.watch` that fails on a live connection (an error, or no answer in 10 s) is sent again with backoff (100 ms, doubling to 5 s) while the connection stays up; until it succeeds the gate holds no count, so every `emit` is refused, and the socket is connected but not **ready**. While not connected, `emit` and `reply` are `503`s and `/healthz` says so ([§7](#7-health-and-openapi)). The same client, and its credit gate, is the base of every front door decree-go has. NATS egress, which writes nothing, follows decree's events on a connection of its own ([§16](#16-nats-egress)).

decree-go never writes messages or runs anything itself, and writes nothing into `.decree/`: the only file it creates there is its lock, and only while it supervises the daemon ([§5](#5-the-daemon)).

## 3. Configuration: `decree-go.yml`

The binary reads the file named by `-config` (default `./decree-go.yml`). A full example:

```yaml
listen: 127.0.0.1:8801 # keep it on localhost behind a reverse proxy
secret_env: DECREE_GO_SECRET # the default bearer secret, read from this environment variable
decree: decree # the decree binary; a name on PATH or a path

daemon:
  enabled: false # true supervises `decree daemon`; in Docker it runs in its own container (compose.yml)
  interval: 2s # passed as --interval

limits:
  max_body_bytes: 262144
  rate_window: 60s
  rate_max: 60 # authenticated requests per window, all endpoints together
  rate_fail_max: 10 # rejected requests per window (bad auth, unknown path, wrong method)

endpoints:
  - path: /notify
    message:
      machine: notify
      params: { title: Untitled, priority: high }

  - path: /notify/{title} # action: emit is the default
    patterns:
      title: "[A-Za-z0-9 _.-]{1,80}"
    message:
      machine: notify
      params:
        title: "{{title}}"
        priority: high

  - path: /comfy/{type}/{name}
    secret_env: COMFY_SECRET # this endpoint's own secret
    patterns: { type: "[a-z0-9-]+", name: "[A-Za-z0-9_.-]+" }
    body: required # required (default), optional or none
    message:
      machine: comfy_image
      params: { workflow: "{{type}}", output_prefix: "comfy/{{name}}" }

  # Answering a run's question, such as an approval, deserves its own secret.
  - path: /approve/{wait_id}
    action: reply # reply to a run waiting in a reply state
    secret_env: DECREE_GO_APPROVE_SECRET
    patterns: { wait_id: "[A-Za-z0-9._-]{1,128}" }
    body: optional # the note
    reply:
      to: "{{wait_id}}"
      event: approve

  # A lease's status, read-only, from the gpu_lease machine's state/ folder.
  # Nothing outside .decree/machines/gpu_lease/state/ is reachable.
  - path: /leases/by-id/{id}
    action: read # GET and HEAD; never runs decree
    secret_env: DECREE_GO_READ_SECRET # state/ holds anything the machine writes
    patterns: { id: "[0-9TZ.-]+-[a-f0-9]{6}" }
    read:
      machine: gpu_lease
      path: "status/leases/{{id}}.json" # under .decree/machines/gpu_lease/state/

  # One run's status: what `decree status <id> --format json` prints,
  # unchanged, or a 404 for an unknown run. A run's events hold what its
  # scripts and decisions put in them, so it takes the read secret.
  - path: /runs/{id}
    action: status # GET and HEAD; runs `decree status`, read-only
    secret_env: DECREE_GO_READ_SECRET
    patterns: { id: '[0-9]{8}T[0-9]{6}\.[0-9]{6}Z-[0-9a-f]{6}' }
    status: { run: "{{id}}" }

# The same over NATS request-reply (SPEC.md §15), for a deployment with a
# NATS server: a request { "id": "<run id>" } on decree.status answers the
# run's status, and { "path": "<file>" } on decree.read.leases a file below
# status/leases/ ({} its listing). The NATS account's publish permissions
# on each subject are the only guard. Add the top-level block
#
# nats:
#   url: nats://nats:4222
#   creds_env: DECREE_GO_NATS_CREDS
#
# and, under endpoints:
#
#   - nats: { subject: decree.status }
#     action: status
#   - nats: { subject: decree.read.leases }
#     action: read
#     read: { machine: gpu_lease, path: status/leases }

# An agent over MCP (SPEC.md §17): run_status, decree://runs/<id> to
# subscribe to, and a tool per emit or read endpoint you offer, on its own
# secret, DECREE_GO_MCP_SECRET. Add the top-level block
#
# mcp: {}
#
# and to each endpoint an agent may use (none is offered by default):
#
#     mcp: true
#
# Whoever holds the MCP secret can then use it, even one with its own
# secret_env.
#
# and, only to let a model answer runs of a machine waiting in a reply
# state (often a person's approval), name it:
#
# mcp: { reply_machines: [review] }
```

It is [`example/.decree/decree-go.yml`](example/.decree/decree-go.yml) in the repository, beside the `compose.yml` that runs it ([§11](#11-command-line-and-packaging)).

An endpoint may take a `nats:` source in place of `path`; [§15](#15-nats-ingress) covers those keys, the top-level `nats:` block, and `status` and `read` endpoints answering NATS requests. The top-level `mcp:` block serves the Model Context Protocol ([§17](#17-mcp)).

**Keys.** Every key is optional except `endpoints`, an `emit` endpoint's `message.machine`, a `reply` endpoint's `reply.to` and `reply.event`, a `read` endpoint's `read.machine`, an HTTP `status` endpoint's `status.run`, and a resolvable secret. The key of the removed built-in endpoints ([§13](#13-differences-from-existentials-decree-webhook)) is not accepted: it is a config error that names the endpoint `action` form. Durations use decree's format: a whole number and `s`, `m`, `h` or `d`.

| Key | Default | Meaning |
| --- | --- | --- |
| `project` | the config's directory, or its parent when the config is in `.decree/` | Directory holding `.decree/`, relative to the config file. |
| `listen` | `127.0.0.1:8801` | Address to listen on. Overridden by `DECREE_GO_LISTEN` if set. |
| `secret_env` | `DECREE_GO_SECRET` | Environment variable holding the default bearer secret. Secrets never appear in the file, so it can be committed. |
| `decree` | `decree` | The decree binary, 0.6.3 or newer: what validation runs, and the daemon decree-go supervises. |
| `daemon.enabled` / `daemon.interval` | `true` / `2s` | Supervise `decree daemon --interval <interval>`. `DECREE_GO_DAEMON` overrides `enabled` ([§11](#11-command-line-and-packaging)); the container image turns it off. |
| `daemon.grace` | `10s` | The start-up grace period of `/healthz`: until it ends, not yet being connected to decree's socket is healthy, so a daemon started beside decree-go (supervised, or in its own container) can come up first ([§7](#7-health-and-openapi)). `0s` has none. Not negative. |
| `limits.*` | as above | Request body cap (`max_body_bytes`, for an endpoint without its own), and the two rate budgets ([§6](#6-limits)). |
| `limits.max_in_flight` | `64` | Emits in flight at once for a machine without a `queue` bound, whose credits are `null` ([§4](#4-handling-a-request)). Positive. |
| `nats.url`, `nats.creds_env` or `nats.nkey_env`, `nats.tls_ca`, `nats.name` | none | The NATS connection of the NATS endpoints ([§15](#15-nats-ingress)); required when one exists. Restart only. |
| `nats.egress` | none | `{ project, subject_prefix, machines }`: publish run events to JetStream ([§16](#16-nats-egress)). Restart only. |
| `mcp.path`, `mcp.secret_env`, `mcp.reply_machines` | none; with the block, `/mcp`, `DECREE_GO_MCP_SECRET`, `[]` | The MCP endpoint ([§17](#17-mcp)): its path (restart only), bearer secret and the machines a `reply_<machine>` tool may answer. |
| `endpoints[].path` | | `/` followed by literal segments and `{name}` segments. One full segment per parameter. An HTTP endpoint has a `path`; a NATS endpoint has `nats` instead. |
| `endpoints[].nats` | | `{ stream, consumer, subject, dead_letter }` for `emit` and `reply`, `{ subject }` alone for `status` and `read`: the endpoint is a NATS endpoint ([§15](#15-nats-ingress)), without `path`, `secret_env`, `patterns` or `body`. |
| `endpoints[].action` | `emit` | `emit`: queue a new message through the socket's `emit` ([§4](#4-handling-a-request)); requires `message` and forbids `reply`. `reply`: reply to a run waiting in a `reply` state through the socket's `reply` ([§4](#4-handling-a-request)); requires `reply` and forbids `message`. `read`: serve `GET` and `HEAD` from one machine's `state/` folder, read-only ([§14](#14-reading-a-machines-state)); requires `read` and forbids `message`, `reply`, `status` and `body`. `status`: answer `GET` and `HEAD` with one run's status, what `decree status <id> --format json` prints ([§4](#4-handling-a-request)); requires `status` (over HTTP) and forbids `message`, `reply`, `read` and `body`. `emit` and `reply` forbid `status`. decree 0.5's `event` is a config error that names `action: reply`. |
| `endpoints[].secret_env` | the top-level one | This endpoint's secret. |
| `endpoints[].patterns` | | Per-parameter regular expression (Go RE2), anchored automatically. It replaces the default pattern: `[A-Za-z0-9._-]{1,128}` for a parameter a `reply` endpoint uses in `reply.to`, or a `status` endpoint in `status.run`, since wait ids and run ids contain `.`; `[A-Za-z0-9_\-!]+` for any other. |
| `endpoints[].body` | `required` for `emit`, `optional` for `reply`; not allowed for `read` or `status` | `required`: a blank body is a 400. `optional`: an empty body is allowed. `none`: any body is a 400. A `reply` endpoint's body is the note. |
| `endpoints[].max_body_bytes` | `limits.max_body_bytes` | `emit` and `reply` over HTTP: the largest body this endpoint takes, larger or smaller than the global limit, and the largest `body` of its MCP tool. Positive, at most 16 MiB (16777216), the longest line decree's socket takes; the body as a JSON string, escapes included, must fit that line. Not for `read`, `status` or a NATS endpoint (whose server's `max_payload` is the limit). |
| `endpoints[].mcp` | `false` | `emit` and `read` over HTTP: whether the endpoint is an MCP tool ([§17](#17-mcp)). Without an `mcp:` block it has no effect. Not for `reply` (see `mcp.reply_machines`), `status` (MCP always offers `run_status`) or a NATS endpoint. |
| `endpoints[].message.machine` | | `emit`: the decree machine, `.decree/machines/<name>/machine.yml` in the project. |
| `endpoints[].message.params` | | `emit`: values for the machine's `data`. A string may contain `{{name}}` placeholders for path parameters; each request converts the substituted string to the data's type ([§4](#4-handling-a-request) step 6). |
| `endpoints[].reply.to` | | `reply`: the wait id of the run to reply to, or its run id (its current wait), a string that may contain `{{name}}` placeholders, such as `'{{wait_id}}'`. |
| `endpoints[].reply.event` | | `reply`: the event the run takes, a string that may contain `{{name}}` placeholders. A literal must match decree's event-name pattern, `^[a-z][a-z0-9_]*(\.[a-z0-9_]+)*$`. |
| `endpoints[].read.machine` | | `read`: the machine whose `state/` folder is served, installed in the project: `.decree/machines/<machine>/machine.yml` exists. |
| `endpoints[].status.run` | | `status` over HTTP: the run id whose status is answered, a string that may contain `{{name}}` placeholders, such as `'{{id}}'`. A NATS `status` endpoint has no `status`: each request names its run ([§15](#15-nats-ingress)). |
| `endpoints[].read.path` | the whole `state/` folder | `read`: a file or directory under `.decree/machines/<machine>/state/`. Relative, of segments matching `[A-Za-z0-9._-]+`, none `.` or `..` and none starting with `.`. It may contain `{{name}}` placeholders for path parameters. It need not exist at startup. |

**Validation.** Every failure here is fatal at startup: the process exits non-zero and lists every error. Nothing serves until all of them pass. Steps 1–3 and 6 apply to HTTP endpoints; a NATS endpoint is checked by the rules of [§15](#15-nats-ingress), and by steps 4 and 5 for its machine and literal params. A config whose endpoints are all NATS endpoints is valid, and needs no bearer secret. The `mcp:` block is checked by the rules of [§17](#17-mcp).

1. **Path shape:** `^/[A-Za-z0-9._\-/{}]+$`, no `..`, no empty segments, every `{name}` a full segment matching `\w+`. No duplicate paths, and no two routes that conflict as `net/http` patterns: `POST <path>` for `emit` and `reply`; `GET <path>` for `status`; `GET <path>` for `read`, and `GET <path>/{rest...}` too when it has no parameters. `/healthz` and `/openapi.json` are reserved ([§7](#7-health-and-openapi)): no path is either, or under either, whatever `DECREE_GO_OPENAPI` says.
2. **Patterns:** every `patterns` key is a parameter of its path, and every pattern compiles.
3. **Action and placeholders:** `action` is `emit`, `reply`, `read` or `status` (`event`, decree 0.5's name, is an error that names `action: reply`), with its required key and without the others'; a mix names the form needed. A `read` or `status` endpoint has no `body`, and a `read` endpoint's `read.path` has the shape of the table above. A `status` endpoint has a non-empty `status.run`. Every `{{name}}` in `params` (`emit`), in `reply.to` and `reply.event` (`reply`), in `read.path` (`read`) or in `status.run` (`status`) is a parameter of the path. Placeholders appear only in string values. Every path parameter is used at least once, so a parameter cannot be silently dropped. A `reply` endpoint has a non-empty `reply.to` and `reply.event`, and a literal `reply.event` matches decree's event-name pattern.
4. **Machine** (`emit` and `read`): `message.machine` or `read.machine` names a machine in the project, a file `.decree/machines/<machine>/machine.yml`.
5. **Params** (`emit` only): every `params` key is in that machine's `data` (read its YAML). A literal value matches the data's type (`string`, `int`, `bool`, or `number`, which takes an int or a float). A value with a placeholder may feed data of any type: each request converts it ([§4](#4-handling-a-request) step 6), and a value that does not convert is that request's `400`.
6. **Secrets:** each referenced environment variable is set, non-blank, and at least 32 characters long, `mcp.secret_env` included.
7. **decree:** the `decree` binary runs, `decree --version` reports 0.6.3 or newer, the first whose daemon serves the socket (a pre-release of 0.6.3, such as `0.6.3-rc.1`, is older, as in semver; an older version is an error that names the version found and the one needed: `decree is version 0.6.2, 0.6.3 or newer is required`), and `decree check --format json` in the project reports `"valid": true`.

A `reply` endpoint is checked for its shape only: which runs are waiting changes over time. Neither does `read.path` have to exist, since state is written over time, nor `status.run`, a run that may come later.

`decree-go -check -config <file>` runs exactly this validation, prints the result and exits 0 or 1, without listening.

## 4. Handling a request

The order is fixed. It is what makes the rate budgets fair ([§6](#6-limits)).

1. **Route.** Match the path (exactly one trailing slash is ignored) against the endpoints, `/healthz` and, when it is on, `/openapi.json`.
   - An unknown path is a 404, charged to the failure budget.
   - A known path with the wrong method is a 405 with `Allow`, also charged to the failure budget: `Allow: POST` for `emit` and `reply`, `Allow: GET, HEAD` for `read` and `status`.
   - A path that is not in canonical form, such as one with a `..` or `.` segment as sent, is unknown: a 404, never a redirect.
2. **Authenticate.** `Authorization: Bearer <secret>`, compared in constant time, lengths checked first. Missing, malformed or wrong: 401, charged to the failure budget.
3. **Budget.** An authenticated request spends from `rate_max`. When it is exhausted: 429 with `Retry-After`.
4. **Validate parameters.** Each is URL-decoded once, then must fully match its pattern and be at most 200 bytes. Otherwise: 400.
5. **Read the body** (`emit` and `reply`; a `read` or `status` endpoint ignores it), at most `max_body_bytes`, the endpoint's own or else the global one. Over the cap: 413. Then apply the endpoint's `body` rule (400 when violated). The body is opaque text, never parsed, but it must be UTF-8 (400 otherwise): the socket carries JSON strings, and a body is never altered to fit one. For `emit`, a non-empty body gets a trailing newline if it lacks one.
6. **Emit** (`action: emit`). Send decree's socket, on decree-go's one connection ([§2](#2-architecture)), through the credit gate below:

   ```json
   {"jsonrpc":"2.0","id":7,"method":"emit","params":{"machine":"<machine>","params":{"<key>":<value>,…},"body":"<body>","idempotency_key":"http:<path>:<key>","traceparent":"…","tracestate":"…"}}
   ```

   - **Machine:** `message.machine`, always: a body can never name another one.
   - **Params:** each takes its value with placeholders substituted, then is converted to the JSON value of the type the machine's `data` gives it, as `decree emit --param` converts it: `int` parses as a 64-bit decimal integer; `number` as an integer, else a finite float; `bool` as `true` or `false`; `string` stays a string, and so does a param the machine does not type. The socket converts nothing. A value that does not convert is a `400` naming the param, `param <key> must be of type <type>`, and nothing is sent. The types are read from `.decree/machines/<machine>/machine.yml` when the config loads (at startup and each reload).
   - **Body:** the body, as the message body. Over the socket a body is never read as frontmatter, so one that starts with `---` (even `---\nmachine: other\n---`) is body, and only the config sets the message's machine and params. Without a body, `""`.
   - **`idempotency_key`:** sent only when the request has an `Idempotency-Key` header: one value of 1 to 255 printable ASCII characters (space to `~`), sent as `http:<path>:<key>`, `<path>` the endpoint's configured `path` (such as `http:/notify/{title}:k1`), so two endpoints never share a key. decree takes keys of at most 255 characters, the prefix included, so a key too long to fit with its prefix is a `400` too, as is a header given twice, empty, or with any other character; nothing is sent. Keys are global to the project and kept 24 hours: a repeat within them queues nothing, and decree answers the first message's id with `"duplicate": true`, which is answered as the first was, `202` with the same id. Every response to a request with a valid key echoes its `Idempotency-Key` header.
   - **Trace context:** `traceparent` and `tracestate` from the request's headers, when they are valid W3C Trace Context; left out otherwise. The run joins the caller's trace.
   - **Timeout:** a call with no answer within 10 s is a `503`; its credit is returned. Once sent, a call is not cut short by the client going away.

   **The credit gate.** decree-go keeps one count for each machine an `emit` endpoint names, from decree's `credits.watch` and its `credits` notifications: how many more messages the machine's `queue` takes. Each `emit` in flight takes one credit; it is returned when nothing was queued (an error, a duplicate, no answer). A machine whose credits are `null` (no `queue`) is bounded by `limits.max_in_flight` emits in flight instead. Every front door draws from this one count, HTTP and NATS ([§15](#15-nats-ingress)), so two endpoints feeding one machine never exceed its credits between them. An empty gate answers at once, a `503` with `Retry-After: 1`, and nothing is sent: a request never waits for credits. The count is decree's latest, so between an `emit`'s answer and the notification that counts it the gate may let one more through, which decree refuses (`-32001`); it never refuses an `emit` decree has room for. A `-32001` sets the machine's count to 0 until the next notification.

   **Reply** (`action: reply`). Send decree's socket:

   ```json
   {"jsonrpc":"2.0","id":8,"method":"reply","params":{"to":"<to>","event":"<event>","note":"<body>","traceparent":"…","tracestate":"…"}}
   ```

   - `<to>` and `<event>` are `reply.to` and `reply.event` with their placeholders substituted.
   - **The note** is the body unchanged (no newline added); an empty body sends no `note`.
   - A reply is not counted against a machine's queue, so it takes no credit. **Trace context and timeout:** as for `emit`.

   **Read** (`action: read`). No decree runs and nothing is written ([§14](#14-reading-a-machines-state)):

   - The path to serve is `read.path` with its placeholders substituted, then, for an endpoint without path parameters, the `<rest>` below its path. Every segment of both must match `[A-Za-z0-9._-]+` and not start with `.`.
   - It is resolved under `.decree/machines/<machine>/state/`, after symlinks, and must stay inside it, with no name below it starting with `.`, and be a regular file or a directory.
   - A file is served with `http.ServeContent`, under a strong `ETag` of its SHA-256; a directory as a JSON listing.

   **Status** (`action: status`). One run's status, read-only, with no daemon and no socket: decree-go runs `decree status --format json -- <run>` in the project, `<run>` being `status.run` with its placeholders substituted (after `--`, so a run id is never read as an option), within 10 s.

   - Its stdout, decree's `schema/v1/cli/status.schema.json` for one run (its derived status and its events), is the response body, passed through unchanged, with `Content-Type: application/json` and `Cache-Control: no-cache`. `HEAD` answers the headers alone.
   - A message still in `inbox/`, whose run has not started, is answered as decree does: `"status": "queued"`, with its `position` among its machine's messages (1 runs next) and whether it is `held`. decree 0.6.3 has no such answer: there it is an unknown run.
   - An unknown run is what that schema documents: nothing on stdout, `error: no run <id> in .decree/runs/` on stderr and exit code 1. That, and only that, is a `404`.
   - Anything else (another exit code or message, stdout that is not one JSON document, no answer within 10 s, or `decree` not starting) is a `500` with `{"error": "could not read the run's status"}`; the reason, decree's first stderr line, is logged with the route, never the run id.
7. **Respond.** Which response is decided by decree's answer and its error code, never by parsing decree's message text:

   | decree's answer | `emit` | `reply` |
   | --- | --- | --- |
   | `{ id }`, or `{ id, duplicate: true }` | `202 {"id", "machine"}` | `202 {"id", "to", "event"}` |
   | `-32602` Invalid params (a param of the wrong type, a depth limit; the run is not waiting, does not accept the event, or already has a reply) | `400 {"error": "<decree's message>"}` | `409 {"error": "<decree's message>"}` |
   | `-32001` Queue full, or the credit gate at 0 | `503`, `Retry-After: 1` | `503`, `Retry-After: 1` |
   | `-32603` Internal error (nothing queued), any other error, not connected, or no answer within 10 s | `503`, `Retry-After: 1` | `503`, `Retry-After: 1` |

   - A `202` means decree owns the message: it answered only once the message was fsynced in `inbox/`, and the daemon runs it at once. There is no `path`: the file is decree's.
   - decree's message is its error's `data` when that is a string (the message `decree` would print), else its `message`.
   - A `503`'s body is `{"error": …}` saying what to do (`the machine's queue is full; try again later`, `decree is not reachable; try again later`, `decree did not answer in time; try again later`, `could not queue the message; try again later`); the details are logged, not returned. Nothing was queued, except that a call with no answer may have been: send it again with the same `Idempotency-Key`, and it is queued once.

   | `read` | Response |
   | --- | --- |
   | a file | 200 with its bytes; 206 for a `Range`; 304 when `If-None-Match` or `If-Modified-Since` says it is unchanged |
   | a directory | 200 with its listing; 304 when `If-None-Match` names its `ETag` |
   | a segment outside `[A-Za-z0-9._-]+` or starting with `.` | 400 |
   | nothing there, outside `state/`, a dotfile, or neither a file nor a directory | 404, spent from the authenticated budget |
   | a read failure | 500 with `{"error": "could not read the state"}`; the reason is logged, not returned |

   | `status` | Response |
   | --- | --- |
   | a run decree has, or a message still queued | 200 with `decree status <id> --format json`'s output, unchanged |
   | a parameter outside its pattern | 400 |
   | no such run | 404 `{"error": "no such run"}`, spent from the authenticated budget, as for `read` |
   | `decree status` failed or did not answer | 500 with `{"error": "could not read the run's status"}`; the reason is logged, not returned |

Every error response is JSON, `{"error": "<message>"}`, with `Content-Type: application/json`.

## 5. The daemon

When `daemon.enabled` is true:

- **Start.** decree-go starts `decree daemon --interval <interval>` in the project after validation and before it listens. The daemon serves `.decree/daemon.sock` once it is up, and decree-go connects to it then ([§2](#2-architecture)); `daemon.grace` keeps `/healthz` healthy meanwhile.
- **Logs.** The daemon's stdout and stderr go to decree-go's log, one record per line, tagged `source=daemon` and `stream=stdout|stderr`.
- **Restart.** If the daemon exits, decree-go restarts it after a back-off (1 s, doubling to 60 s at most). The back-off resets once the daemon has run for 5 minutes. Each restart is logged with the exit status.
- **Another daemon owns the project.** When decree exits 75 with `another daemon owns this project` on stderr, starting it again would find the same, so decree-go does not. It logs `daemon exited; not restarting it` once, with decree's message and what to do, and `/healthz` is a 503 with that as `daemon.error`. It keeps serving, and what the other daemon's socket takes still runs. Stop the other daemon and restart decree-go, or set `daemon.enabled: false` to use the other one. (decree 0.6.3 runs a second daemon beside the first, and never exits so.)
- **Shutdown.** On SIGTERM or SIGINT, decree-go stops accepting requests and finishes in-flight ones (up to 10 s). It then sends SIGTERM to the daemon and waits up to 15 s; decree then interrupts the running script, records `interrupted` and exits. Only after that does it send SIGKILL.
- **One daemon only.** decree-go never runs two daemons for one project. It holds an exclusive `flock` on `<project>/.decree/decree-go.lock` while it runs, and a second decree-go for the same project exits with an error.

When it is false, decree-go takes no lock and writes nothing in `.decree/`, so `.decree/` may be read-only: every message goes through the socket of a daemon that something else runs (decree's own lock keeps that to one). Until that daemon serves the socket, `emit` and `reply` are `503`s with `Retry-After`; `read` endpoints, which are file-based, and `status` endpoints, which run `decree status` themselves, work with no daemon at all.
- **`/healthz`** reports the daemon's state and the socket's ([§7](#7-health-and-openapi)).

A config change never restarts the daemon, because that would interrupt the running script and leave the run waiting for `decree retry`.

## 6. Limits

- **Body.** Over `max_body_bytes`, the endpoint's own or else `limits.max_body_bytes`: 413.
- **Rate.** There are two fixed-window budgets, global rather than per IP (behind a proxy every request has one source address):
  - **failures** (`rate_fail_max`): spent only by requests that fail routing, the method check or authentication. This is the brute-force brake.
  - **all** (`rate_max`): spent only by requests that authenticated. A 400 from an authenticated caller is a client bug, not an attack, so it spends from this budget, not the failure budget.

  Authentication happens before either budget is consulted. So unauthenticated traffic can exhaust only the failure budget, and can never lock out a caller holding the right secret. existential learned this the hard way: ten bad requests a minute took its whole pipeline down.
- **When the failure budget is exhausted,** rejected requests get 429 instead of 401, 404 or 405. Authenticated requests are unaffected.

## 7. Health and OpenAPI

Besides the configured endpoints and the MCP endpoint ([§17](#17-mcp)), decree-go serves two paths. Neither takes auth, and a configured endpoint may use neither, nor a path under either (a startup error), whatever `DECREE_GO_OPENAPI` says.

| Endpoint | Auth | Does |
| --- | --- | --- |
| `GET /healthz` | none | Always served. 200 `{"ok": true, "daemon": {"enabled", "running", "pid", "restarts", "since", "error" (only when it is not restarted)}, "socket": {"path": ".decree/daemon.sock", "connected", "ready", "since", "grace"}, "nats": {"connected", "since"}, "config": {"loaded_at", "error": null}}`, `nats` present only when the config has a `nats:` block. 503 with the same body when the daemon is enabled but not running, decree's socket is not connected and ready, or NATS is not connected, once the start-up grace period (`daemon.grace`, 10 s by default, from startup) has ended, or the last config reload failed. `socket` and `nats` name the dependencies: `since` is when each connected or was lost (null before it first connected); `ready` whether the socket's `credits.watch` succeeded on this connection ([§2](#2-architecture)), for HTTP and NATS alike; and `grace` whether the grace period lasts. Exempt from rate limits. |
| `GET /openapi.json` | none | Served only when `DECREE_GO_OPENAPI` is `true` ([§11](#11-command-line-and-packaging)); otherwise a 404 like any unknown path. An OpenAPI 3.1 document of every configured HTTP endpoint, `/healthz` and itself (NATS endpoints are not HTTP, and are left out, as is the MCP endpoint, which describes itself to an MCP client): paths, path parameters with their patterns, the bearer scheme, request bodies as `text/plain`, and each endpoint's responses by its action ([§4](#4-handling-a-request), steps 6 and 7). A `read` endpoint is documented as `GET` and `HEAD` with its path parameters, `<path>/{rest}` beside it when it has none, the listing schema, file responses with the content types of [§14](#14-reading-a-machines-state), `304`, `404` and the bearer scheme. A `status` endpoint is documented as `GET` and `HEAD` with its path parameters, a `200` of `application/json` (decree's run status), `404`, `500` and the bearer scheme. Generated from the loaded config, so it follows reloads. Exempt from rate limits. |

Serving the document is opt-in because it lists every path.

## 8. Reloading the config

- **When.** decree-go polls the modification time of the config file, and of the `machine.yml` of each machine it names (one that is not there yet included), every 2 s, polling rather than watching, because editors and bind mounts replace the inode.
- **What it does.** On a change it waits 300 ms, so it never reads a half-written file, then loads and fully validates the new config ([§3](#3-configuration-decree-goyml), steps 1–6; step 7 only when `decree` or `project` changed).
- **If the new config is valid,** decree-go swaps the route table atomically: requests in flight finish on the old one. The new table reads every secret again, so a changed `secret_env` takes effect. The daemon is not restarted.
- **If it is invalid,** decree-go keeps serving the old config, logs every error, and reports it in `/healthz` (a 503) until a valid config loads. It tries the new config again when the config file or one of its machines' `machine.yml` files changes, so a config deployed before the machine, or the param, it needs is loaded once that is there; and every 30 s besides, for what no watched file holds, logging the error again only when it differs.
- **A changed `machine.yml`** reloads the config as a changed config does: its `data` types and descriptions apply without touching the config. One that no longer fits the config (a param removed, or YAML that does not parse) is an invalid config, as above: the old route table keeps serving, and `/healthz` says why.
- **NATS endpoints** follow a valid reload too: a consumer starts for each added NATS endpoint and stops for each removed one, and changed params and patterns apply without stopping it; one whose `nats` source or `action` changed is stopped and started again. The NATS service's endpoints (`status` and `read`) follow too ([§15](#15-nats-ingress)).
- **MCP tools** follow a valid reload too, and each session is told when the tool list changed ([§17](#17-mcp)).
- **What reload cannot change:** `listen`, `project`, `daemon.*`, the `nats:` connection block, `nats.egress`, the presence of the `mcp:` block and `mcp.path` take effect only on restart, and decree-go logs a warning naming the key (`nats`, `nats.egress`, `mcp` or `mcp.path`). The environment (§11) is read at startup only.

## 9. Logging and tracing

- **Format.** Logs are JSON lines on stderr (`log/slog`).
- **One record per request:** `method`, `route` (the configured pattern, never the raw path, so parameter values stay out of logs; a request below a `read` endpoint's path logs the endpoint's path, never the file asked for), `status`, `duration_ms`, `message_id` when a message or reply was queued (or a duplicate answered), and `trace_id` when the request carried a valid `traceparent`.
- **The socket:** a record when decree-go connects to decree's socket and when it loses the connection, and one for each `503` that was not a full queue, with the route, the machine and the reason.
- **NATS endpoints:** each record names the endpoint's `stream` and `consumer`, never a subject token, a header value or a body, as a request record names the route and never the path; a message decree refuses is logged with decree's message ([§15](#15-nats-ingress)). The NATS URL is logged without its user info.
- **NATS requests** ([§15](#15-nats-ingress)): one record per request, `NATS request`, with the endpoint (`nats:<subject>`), its action, the code answered (`200`, or the error code) and `duration_ms`, never the payload, so never a run id or a file name; a `500`'s reason is logged with the endpoint.
- **MCP tool calls** ([§17](#17-mcp)): one record per call, `MCP tool call`, with the tool, the code answered, `duration_ms` and the `message_id`, never an argument.
- **Never logged:** secrets, bodies (notes included) and parameter values, so neither a wait id nor an event taken from the path, nor a run id a `status` endpoint answered, nor a file name a `read` endpoint served.
- **Startup records** list every route with its action, the machine an `emit` endpoint emits to or a `read` endpoint reads, and the daemon command line; each NATS request endpoint is logged as it starts, with its action and, for `read`, its machine.
- **Traces.** decree writes the trace itself (`runs/<id>/traces.jsonl`). decree-go only passes `traceparent` on, so a caller that traces its request sees the decree run as part of the same trace.

## 10. Security

decree's [SECURITY.md](https://github.com/jtmckay/decree/blob/main/SECURITY.md) applies in full. A message is an instruction to the machines it names, and decree's built-in machines run Claude with your permissions. So an endpoint secret is as powerful as shell access to whatever those machines do. Hence:

- **Secrets** come only from the environment and are at least 32 characters. Generate one with `openssl rand -hex 32`. Give an endpoint that reaches a powerful machine its own `secret_env`.
- **Approval endpoints get their own secret.** An `action: reply` endpoint answers a question a run is waiting on in a `reply` state, often an approval. Answering a run's question, such as an approval, deserves its own secret: give each `reply` endpoint its own `secret_env`, as the example's `/approve/{wait_id}` does with `DECREE_GO_APPROVE_SECRET`, so a caller that may queue messages cannot also approve them.
- **Read endpoints get their own secret.** A machine's `state/` can hold anything the machine writes, so give each `read` endpoint its own `secret_env`, as the example's `/leases/by-id/{id}` does with `DECREE_GO_READ_SECRET`. So does a `status` endpoint: a run's events hold what its scripts and decisions put in them (states, events, notes, a model's reasons), and the example's `/runs/{id}` takes `DECREE_GO_READ_SECRET` too, not the secret that may queue work.
- **A status endpoint runs `decree status`, read-only,** with the run id as one argument after `--`: no shell, and an id that starts with `-` is never an option. Its path parameter is restricted by its pattern (`[A-Za-z0-9._-]{1,128}` by default), a NATS request's id by that same pattern. It writes nothing.
- **A read endpoint reaches one machine's `state/` only,** never its `runs/`, `inbox/`, `scripts/` or `.env`, nor another machine's: `read.path` and each requested segment are `[A-Za-z0-9._-]+` without a leading dot, and the path, after symlinks, must lie inside the machine's resolved `state/` folder, or it is a 404. It never runs decree and never writes. The container needs no change: `.decree/` is already mounted read-only.
- **Least privilege in a container: connect, never write.** decree-go needs no write access to `inbox/`, or anywhere in `.decree/`: it queues by connecting to `.decree/daemon.sock`. Connecting is the same power as writing a message to `inbox/`, and no more: the daemon gives the socket `inbox/`'s owner and group, connectable by the owner when `inbox/` is owner-writable and by the group when it is group-writable, others never. So decree-go runs as `inbox/`'s owner or in its group: one uid/gid for both containers, decree-go's and the daemon's. And `.decree/` is on a local volume or bind mount the two share on one host, since a Unix socket does not cross a network filesystem. The image's `Dockerfile` comments and `example/compose.yml` say so.
- **Listen on localhost by default.** Expose the service only through a TLS reverse proxy.
- **Path parameters reach decree only as JSON values** of the socket's `emit` params, converted to their data's type, or `reply`'s `to` and `event`: no shell, no YAML written by decree-go, and restricted by their pattern. A message body reaches decree only as `emit`'s `body`, never read as frontmatter; a note only as `reply`'s `note`.
- **No endpoint can choose the machine:** `message.machine` is fixed in the config, and a placeholder is not allowed there.
- **NATS subjects are guarded by the NATS account alone.** A NATS endpoint takes no bearer secret: the account's publish permissions are the only guard on who may publish to an ingress, reply or request subject. A reply is often a person's approval, so grant publish on each reply subject only to the service that may answer it; and a `status` or `read` subject answers what a `status` or `read` endpoint over HTTP would answer behind its own secret, so grant publish on each only to the services that may read it ([§15](#15-nats-ingress)).
- **The MCP endpoint** has its own secret, which reaches the machine of every endpoint offered as a tool: each `emit` and `read` endpoint over HTTP that says `mcp: true`, one with its own `secret_env` included, and none by default. It answers a waiting run only of the machines `mcp.reply_machines` lists, none by default: a reply is often a person's approval, and that list is the only guard ([§17](#17-mcp)).
- **The OpenAPI document is off by default.** It reveals paths, not secrets, but lists every one; set `DECREE_GO_OPENAPI=true` only where that is wanted.

## 11. Command line and packaging

```text
decree-go [-config decree-go.yml] [-check] [-healthcheck]
```

- **`-check`:** validate the config ([§3](#3-configuration-decree-goyml)) and exit.
- **`-healthcheck`:** request `GET /healthz` on the configured listen address, then exit 0 on 200 and 1 otherwise. This is for container health checks with no curl.
- **Environment variables,** read at startup:

  | Variable | Default | Meaning |
  | --- | --- | --- |
  | `DECREE_GO_SECRET` | | The default bearer secret, at least 32 characters. Its name is the config's `secret_env`; each endpoint's own `secret_env` names another variable. |
  | `DECREE_GO_MCP_SECRET` | | The MCP endpoint's bearer secret, at least 32 characters, when the config has an `mcp:` block ([§17](#17-mcp)). Its name is `mcp.secret_env`. |
  | `DECREE_GO_LISTEN` | | Overrides `listen` when set and non-empty. |
  | `DECREE_GO_DAEMON` | | Overrides `daemon.enabled` when set and non-empty: `true` or `false`. Any other value is a config error. |
  | `DECREE_GO_OPENAPI` | `false` | `true` serves `GET /openapi.json`; `false`, unset or empty does not. Any other value is a startup error. |
- **Releases:** the container image below is the supported way to run decree-go. `.github/workflows/docker.yml` publishes it to `ghcr.io/jtmckay/decree-go`: `X.Y.Z`, `X.Y` and `latest` for a `vX.Y.Z` tag, `main` and `sha-<commit>` for the main branch. The binary inside is static (`CGO_ENABLED=0`) and reports the tag or commit with `-version`.
- **`example/`:** `.decree/decree-go.yml`, the example config of §3; its machines in `.decree/machines/` (`notify`, `comfy_image`, `gpu_lease`, `review`), of which `notify` has `concurrency: 1` and `queue: 1` and a script that takes 30 s, so a full queue and its `503` can be tried, and `review` waits in a `reply` state, with `queue: 5`; and `compose.yml`, three containers:
  - `nats`, built from `example/nats/` (`nats-server` and the `nats` CLI): JetStream, and the stream `DECREE` covering the ingress and egress subjects, `decree.emit.>`, `decree.reply.>` and `decree.runs.>` (`stream.json`), created at start when missing, since decree-go creates no stream; its health check is that the stream exists;
  - `decree`, built from `example/daemon/Dockerfile` (decree `v0.6.3`), running `decree install && decree daemon` with the project read-write: decree 0.6 installs a project's plugins before the daemon runs;
  - `decree-go`, from the image, on `.decree/decree-go.compose.yml` once `nats` is healthy: HTTP emit endpoints (`/notify/{title}`, `/review`), a NATS `emit` endpoint (`decree.emit.review`), a NATS `reply` endpoint (`decree.reply.review`), a NATS `status` endpoint (`decree.status`, outside the stream, as Requests in [§15](#15-nats-ingress) says), egress and MCP, with `DECREE_GO_SECRET` and `DECREE_GO_MCP_SECRET` from `.env`, and `.decree/` read-only.

  `decree` and `decree-go` run as one uid/gid and share `.decree/`, a local bind mount, so decree-go can connect to the daemon's socket ([§10](#10-security)).
- **`decree-go.schema.json`:** a JSON Schema of the config, so an editor completes keys. Point a config at it with `# yaml-language-server: $schema=…`, as decree's machines do.
- **Container image.** The `Dockerfile` ships decree-go and the `decree` binary its validation runs, decree `v0.6.3` by default (the `DECREE_TAG` build argument). It reads `/project/.decree/decree-go.yml`, mounted read-only, and sets `DECREE_GO_DAEMON=false`: the daemon runs the project's scripts, which need their own tools and write access to the project, so it runs in a container of its own, and decree-go reaches it through `.decree/daemon.sock`, as `inbox/`'s owner or in its group ([§10](#10-security)). Its stop grace period must cover the 10 s of in-flight requests ([§5](#5-the-daemon)); the example gives it 15 s. **One container** is the alternative for a deployment that wants it: an image built `FROM ghcr.io/jtmckay/decree-go` that adds the tools the project's scripts need, run with `DECREE_GO_DAEMON=true` and the project mounted read-write at `/project`, so decree-go supervises the daemon ([§5](#5-the-daemon)). Its cost: the network-facing process then has write access to the project, and runs the scripts' tools beside it.

## 12. Testing

- **Stub `decree`** (`internal/decreetest`). Unit and handler tests (`httptest`) use a stub `decree` executable written into a temp directory. It records its argv and working directory, and answers as decree 0.6.3 does for `check`, `--version` (`decree 0.6.3`), `daemon` and `status <id> --format json`; `check` follows decree's `--format json` schema (`schema/v1/cli/check.schema.json`), and `status` prints what a test set for a run, fails as decree does for an unknown id (`error: no run <id> in .decree/runs/`, exit code 1), or fails otherwise when a test says so.
- **Stub socket** (`decreetest.ServeSocket`). It serves decree 0.6.3's socket protocol on a temp project's `.decree/daemon.sock`: `emit`, `reply`, `credits` and `credits.watch`, with queue bounds, idempotency keys and a second reply refused. It records each request, and a test can make it answer `-32602`, `-32001` or `-32603`, answer late, send a `credits` notification, or close and reopen as a daemon that stops and starts.
- **Golden tests** for the exact `emit` params sent to the socket per endpoint, and for the OpenAPI document. Tests of the exact `reply` params, with and without a note.
- **Properties of the old service, kept as tests:**
  - authentication before budgets;
  - neither budget can starve the other;
  - a 400 from an authenticated caller does not spend the failure budget;
  - a 405 for a wrong method;
  - one trailing slash ignored;
  - a parameter with characters outside its pattern rejected, not repaired;
  - no `decree` process runs for a request, but a `status` endpoint's `decree status`;
  - `traceparent` passed only when valid.
- **Socket client tests:** the credit gate (a bounded machine, a `null` one bounded by `max_in_flight`, a full queue, a duplicate, a timeout returning its credit, two endpoints sharing one machine's count), reconnecting with the watch renewed, and each answer of step 7.
- **Supervision tests** with a stub daemon: restart with back-off, back-off reset, graceful SIGTERM, then SIGKILL after the timeout, and the lock refusing a second instance.
- **Reload tests:** an atomic swap on a valid change; a config refused for a missing machine or param loaded once its `machine.yml` has it, and one refused for something else tried again, its error logged once; old config kept and `/healthz` 503 on an invalid one; the daemon untouched.
- **End-to-end test** (skipped with a note when `decree`, 0.6.3 or newer, is not on `PATH`): a temp project in decree 0.6's layout, each machine a `machines/<name>/machine.yml` with its scripts in `machines/<name>/scripts/`, and one machine whose script records its `DECREE_DATA_*`. decree-go supervises the real daemon through a wrapper that logs every `decree` command line, and waits until `/healthz` says the socket is connected. A POST becomes a `202`, and the test waits until the run is `done` and checks the recorded params; `rounds=2` reaches the run as the integer 2 with a body that opens with `---\nmachine: other\n---` unchanged, and `rounds=two` is a `400` naming `rounds`. One request sent twice with `Idempotency-Key: k1` is two `202`s with one id, and one run. A machine with `queue: 1`, one run holding its slot and one message waiting, answers `503` with `Retry-After: 1`, and nothing more is queued. Then a run of a machine with a `reply` state waits; a POST with a note to an `action: reply` endpoint, on its own secret, is a `202`, a second reply a `409` with decree's message, and the run finishes. The wrapper logged no `emit` or `reply`: no request ran `decree`.
- **NATS end-to-end test** (`TestEndToEndNATS`, skipped with a note when `decree`, 0.6.3 or newer, is not on `PATH`): the real `decree daemon` in a process of its own, as in the compose example, an in-process `nats-server` with one stream for the ingress and egress subjects, and decree-go as a process of its own (the test binary run again as decree-go), so it can be killed. A message published to the ingress subject runs, and that run's events arrive on the egress subject in `seq` order, each once after dedupe by `Nats-Msg-Id`. 20 messages, with decree-go killed (SIGKILL) after the 10th ack and started again: once the queue drains, exactly 20 runs exist, one per message. With a machine's `queue` full, messages published then are not fetched, and are once it drains. An HTTP `emit` and an MCP tool call each start a run. Then, NATS only, with no HTTP endpoint configured: a message starts a run that waits in a `reply` state, its `waiting` event, with `wait_id` and `options`, arrives on the egress subject, a reply published to the reply subject with that `wait_id` resumes it, its `run_finished` arrives, and a request to the NATS `status` subject answers it finished. Last, every run's events arrived in `seq` order, each once after dedupe, none missing. The log names each case.
- **Compose example tests:** `example/compose.yml` runs `nats`, `decree` and `decree-go`, with one `user` for `decree` and `decree-go` and `.decree/` shared (read-only for decree-go); `docker compose config` finds it valid when Docker is available; and `.decree/decree-go.compose.yml` matches the schema and passes `-check`.
- **Read endpoint tests** (`httptest` and temp directories): the listing; a file, with each content type; `HEAD`, `Range`, `If-None-Match` with `304`, and `405` with `Allow`; a 404 for a missing file, a dotfile reached through a symlink, a symlink out of `state/`, and a FIFO; a 400 for a bad segment, a `..` that reaches the endpoint (`..%2f`) and an encoded `%2e%2e`; placeholders; truncation at 1000 entries; the auth and budget order; validation errors; and the OpenAPI document of each form (golden).
- **Status endpoint tests** (`httptest` and the stub `decree`): a run's status passed through unchanged; an unknown run a `404` spent from the authenticated budget; a failure and a timeout a `500`, logged with the route and never the id; `HEAD`; `405` with `Allow: GET, HEAD`; validation errors; and the OpenAPI document (golden).
- **NATS request tests** (`internal/natsingress`, and `cmd/decree-go` for `-check` and `$SRV.INFO`) run an in-process `nats-server` and the stub `decree`: a status request answered with the run's status, `404` and `400`; payloads of other shapes; a read request answered with a listing, a file with its headers, `400` for a bad segment and `404` for what lies outside `state/`; `413` for a file over `max_payload`; `$SRV.INFO.decree-go` listing one endpoint each; and reloads.
- **Name test:** `TestNoOldName` fails if a file names the project by an old name, outside `.decree/` (whose orders and run history keep it), §13 and the README's note on the old image.
- **NATS ingress tests** (`internal/natsingress`, and `cmd/decree-go` for shutdown and `-check`) run an in-process `nats-server` with JetStream (`internal/natstest`) and the stub socket, never the network: emits with their idempotency keys acked; two endpoints sharing a machine's 2 credits; `-32001` held with `InProgress`, then acked once the credits rise, or nakked after `AckWait`; `-32602` to `dead_letter` and termed, or termed and logged; a lost ack redelivered and answered as a duplicate; `-32603` and a socket down; replies, and a redelivered reply termed at info; reloads; SIGTERM with emits in flight; and the config rules. A `credits.watch` answered `-32603` is retried without reconnecting, with `/healthz` unhealthy past the grace until it succeeds.
- **NATS egress tests** (`internal/natsegress`, and `cmd/decree-go` for start and isolation) run an in-process `nats-server` with JetStream and the stub socket, which streams `event` and `events.overflow` notifications, replays from `after`, and answers `truncated`: three events of a run on their subjects in `seq` order, with `Nats-Msg-Id` and the CloudEvents headers; a restart that subscribes from the stored cursor, a consumer seeing each event once; `events.overflow` resubscribing from its cursor; `truncated` logged; `machines` filtering; a socket restart; a publish retried until a stream covers it; no stream at start, a non-zero exit naming the subject; and an HTTP and a NATS emit answered while the egress's NATS connection is blocked (a proxy, `natstest.Proxy`, that stops carrying one client's connection).
- **MCP tests** (`internal/server`, the SDK's client over `httptest` with the stub socket and the stub `decree`; `internal/config` for its rules): the tool list (one per endpoint offered with its params' schema, `run_status`, `reply_review` alone; only with `mcp: true`, whatever the `secret_env`, and a warning when none is); descriptions from `machine.yml`; read tools (listings, text, base64, a missing file, nothing outside `state/`); a `max_body_bytes` of an endpoint's own; an emit tool queuing what HTTP would and refusing a param of the wrong type, a pattern, a body rule or size before the stub; a full queue, decree's `-32001`, `-32602` and no daemon; `401` on the failure budget and the auth-then-budget order; `405`; `run_status`; the reply allowlist (a run of `review` reaches the stub, another machine's run, an unknown run and a wait id do not); a resource update on a run's `run_finished`, and after the socket restarts; the attention and run resources; a reload changing the tools and warning for `mcp.path`; and tool call records without arguments.
- **The gate** runs `gofmt -l`, `go vet ./...` and `go test -race ./...`.

## 13. Differences from existential's decree-webhook

| decree-webhook (decree 0.4) | decree-go (decree 0.6) | Why |
| --- | --- | --- |
| Writes the inbox file itself: `routine:` plus free frontmatter keys | Hands decree's daemon an `emit` over its socket, `{ machine, params, body }` (order 12; before it, each request ran `decree emit --machine … --param …`) | 0.5 names `machine:`, and passes data as typed `params` validated against the machine's `data`. Free frontmatter keys no longer reach scripts. A `decree emit` process loaded and checked every machine to write one file, which the daemon found only at its next poll; the socket's `emit` answers once the message is fsynced and starts its run at once. |
| Filename `<routine>-<HHMMSS>.md`, `O_EXCL` and a discriminator for same-second collisions | decree's ids (`YYYYMMDDTHHMMSSZ-xxxxxx`), written atomically by `emit` | 0.5's ids are unique and its writer is atomic, so the collision workaround and the chain-number rule (`-0`, at most 100) are gone. |
| Frontmatter built as a YAML node tree to block injection | Values passed as typed JSON values in the socket's `emit` params; decree writes the YAML | The injection boundary is now decree's serializer, and there is no shell. Over the socket a body is never read as frontmatter, so the empty frontmatter block decree-go once put before it is gone. |
| `secret:` in the config file (rendered from a template) | `secret_env:` names an environment variable | The config can be committed; secrets live in the environment. |
| Wrong method is a 404 (Express parity) | 405 with `Allow` | No legacy callers to keep compatible with. Both are charged to the failure budget. |
| Exit on config change; the container restarts | Validated atomic swap; the old config is kept if the new one is invalid | No dropped requests, and when decree-go supervises the daemon, restarting it would interrupt the running script. |
| A separate container for the daemon | Still a separate container in Docker; decree-go supervises `decree daemon` when `daemon.enabled` is true | The daemon's image is the project's, with its scripts' tools; the request-facing container stays minimal and can only queue messages. Outside Docker, supervising it keeps one process to run. |
| Inbox only | Reply endpoints and opt-in OpenAPI: an endpoint with `action: reply` replies to a run waiting in a `reply` state, and `GET /openapi.json` is served when `DECREE_GO_OPENAPI=true` | decree's replies (0.5's `person` state, 0.6's `reply` state) make approvals natural over HTTP, each on its own path, secret, patterns and rate budget. This replaced built-ins (a `builtins` config with `GET /runs/{id}` and `POST /runs/{wait_id}/replies/{event}`), removed in migration 08: every endpoint is configured. Order 15's `action: status` restores run status as a configured endpoint, such as `GET /runs/{id}`, on its own path, secret and patterns, and over NATS. |
| No tracing | `traceparent` passed through to the run | decree 0.5 runs are OpenTelemetry traces. |
| Inbox only: reading a machine's state needs shell access | `action: read` serves one machine's `state/` folder over `GET` and `HEAD`, read-only ([§14](#14-reading-a-machines-state)) | A machine or a service on another host can check a lease or find a service from `decree_lease`'s or `decree_registry`'s state with `curl`, on its own secret, without access to the project. |
| `201 Created` once `decree emit` or `decree reply` exited 0 | `202 Accepted` once decree's socket answered with an `id` | Order 12: the `id` means decree owns the message (it is fsynced in `inbox/`), and the work it starts runs later: accepted, not yet done. |
| The response carried `path`, the queued file in `inbox/` | No `path`: `{"id", "machine"}` for `emit`, `{"id", "to", "event"}` for `reply` | Order 12: the socket answers only the id; the file is decree's, claimed and moved as it runs. |
| A repeated request queued a second message | An `emit` request's `Idempotency-Key` header (1 to 255 printable ASCII) is sent as `idempotency_key` `http:<path>:<key>`; a repeat within 24 hours answers the first `202` and id, and the header is echoed | Order 12, after the IETF `Idempotency-Key` draft and Stripe's idempotent requests: a client that saw no answer sends again without queueing twice. |
| `500 {"error": "could not queue …"}` for anything but decree's exit 1, and no back-pressure | `503` with `Retry-After: 1` for a full queue (`-32001`), an empty credit gate, `-32603`, no connection to the socket, or no answer within 10 s; `400`/`409` for `-32602` as before | Order 12: each says "nothing queued, try again", with credit-based flow control (AMQP prefetch, HTTP/2 `WINDOW_UPDATE`) refusing at once rather than piling work up; `Retry-After` per RFC 9110 §10.2.3. A failure is no longer one exit code for a full disk and a bad param alike. |
| Named for its HTTP front door: decree-go-rest, image `ghcr.io/jtmckay/decree-go-rest` | decree-go: module `github.com/jtmckay/decree-go`, command and binary `decree-go`, config `decree-go.yml` with `decree-go.schema.json`, environment prefix `DECREE_GO_`, image `ghcr.io/jtmckay/decree-go` | Order 11: NATS and MCP front doors join HTTP (orders 13–16), so "rest" no longer describes it, and the repository is already `jtmckay/decree-go`. A clean break, as order 07's rename was: a `DECREE_GO_REST_*` variable and a `decree-go-rest.yml` are not read, and the old image is no longer published. |
| HTTP only | NATS ingress: an endpoint with a `nats:` source is a JetStream durable pull consumer, each message emitted or replied through the socket, fetched only when the machine's credits allow and acked once decree answers an id ([§15](#15-nats-ingress)) | Order 13: systems that publish to NATS trigger decree without an HTTP hop, with JetStream's acks, `Nak` and `Term` carrying decree's answers, and the credit gate shared with HTTP. |
| No way to ask how one run is doing | `action: status`: one run's status, what `decree status <id> --format json` prints, unchanged, over HTTP `GET` or a NATS request ([§4](#4-handling-a-request), [§15](#15-nats-ingress)) | Order 15: a caller asks about its run when it wants to, rather than following every event; it needs no daemon. |
| No way to learn how a run went | NATS egress: every run event the socket streams is published to JetStream, `<prefix>.runs.<machine>.<run>.<type>`, as a CloudEvent, with a cursor in JetStream KV ([§16](#16-nats-egress)) | Order 14: a caller follows its runs without reading `runs/`, and a restart loses and repeats nothing a consumer sees within the duplicate window. |
| HTTP and NATS only | MCP: the Streamable HTTP transport at `mcp.path`, behind its own secret and the rate budgets: one tool per HTTP `emit` and `read` endpoint offered (its path parameters typed from the machine's data, its idempotency keys `mcp:<path>:<key>`), `run_status`, and `reply_<machine>` only for the machines `mcp.reply_machines` lists (none by default), each answering only runs of its machine; `.decree/attention/` and each run's status as resources, a run's subscribed to by its events ([§17](#17-mcp)) | Order 16: an agent without a shell, or without access to the project, starts work, follows it and answers it, through the same socket and credit gate as HTTP and NATS. |
| Written for decree 0.4 | decree 0.6.3 or newer: `action: reply` replies through the socket's `reply`; machines are `.decree/machines/<name>/machine.yml`; the example's daemon runs `decree install && decree daemon` | Migration 09 moved from decree 0.5 to 0.6 and follows 0.6's names, without legacy aliases: `decree event` became `decree reply`, a `person` state a `reply` state, and a machine file a directory. So `action: event` is a config error that names `action: reply`. Order 12 requires 0.6.3, whose daemon serves `.decree/daemon.sock`; an older decree fails validation step 7, naming both versions. |

**Kept unchanged:**

- routes defined in configuration;
- opaque bodies;
- per-endpoint bearer secrets of 32 or more characters, compared in constant time;
- restricted path parameters (reject, never repair);
- one trailing slash ignored;
- the two global rate budgets with authentication first;
- body cap;
- startup validation that refuses to serve a half-working route table;
- a health check that needs no curl;
- golden tests of what reaches decree.

## 14. Reading a machine's state

A decree machine keeps what others may read in its `state/` folder: `decree_lease` writes `state/status/leases/<id>.json` and `state/status/resources/<resource>.json`, and `decree_registry` writes `state/health.json`. An endpoint with `action: read` serves files from one machine's `state/` folder over HTTP, read-only. It never runs decree and never writes. Nothing outside `.decree/machines/<machine>/state/` can be reached through it.

```yaml
endpoints:
  # A directory: GET /leases lists it; GET /leases/<file> returns one file in it, at any
  # depth below (GET /leases/sub/x.json).
  - path: /leases
    action: read
    secret_env: DECREE_GO_READ_SECRET
    read:
      machine: gpu_lease
      path: status/leases # under .decree/machines/gpu_lease/state/

  # One file per request, named by a path parameter.
  - path: /leases/by-id/{id}
    action: read
    patterns: { id: "[0-9TZ.-]+-[a-f0-9]{6}" }
    read:
      machine: gpu_lease
      path: status/leases/{{id}}.json

  # The whole state folder of a machine.
  - path: /registry
    action: read
    read: { machine: decree_registry }
```

The keys and their validation are in [§3](#3-configuration-decree-goyml). A `read` endpoint may instead answer NATS requests, by the same rules ([§15](#15-nats-ingress), Requests).

**Handling a request.** Steps 1–4 of [§4](#4-handling-a-request) apply unchanged: routing, authentication, the budget and the parameters. A `read` endpoint answers `GET` and `HEAD`; any other method is a 405 with `Allow: GET, HEAD`, charged to the failure budget.

**What is served** is decided per request:

- **No path parameters, and `read.path` is a directory.** The endpoint's own path (`/leases`, `/leases/`) returns the listing. `<endpoint path>/<rest>` returns the file or directory at `<rest>` below it, at any depth. Each segment of `<rest>`, URL-decoded once, must match `[A-Za-z0-9._-]+` and must not start with `.`; otherwise it is a 400. So `/leases/..%2f..%2fscripts` and `/leases/%2e%2e` are 400s, while `/leases/../scripts` as sent fails routing (step 1) and is a 404.
- **`read.path` is a file.** The endpoint's path returns it, and nothing below it is served: a 404.
- **`read.path` has placeholders.** The substituted path is served, whether it is a file or a directory; there is no `<rest>`. A substituted value that makes a segment invalid, such as one starting with `.`, which a parameter's pattern may allow, is a 400.
- **Nothing there:** a 404. The route matched, so it spends from the authenticated budget, not the failure budget. A machine that has written no `state/` yet is a 404 too.

**Containment.**

- The resolved path, after symlinks (`filepath.EvalSymlinks`), must be inside the machine's resolved `state/` folder, and none of its names below that folder may start with `.`. Otherwise it is a 404, the same as missing, so a symlink cannot reveal anything outside, nor a hidden file inside.
- Only regular files and directories are served. Anything else, such as a FIFO or a device, is a 404.
- Names starting with `.` are never served and never listed.
- A failure to read what passed these checks, such as a permission error, is a 500 with `{"error": "could not read the state"}`; the reason is logged with the route, never the file's name.

**A file** is served with `http.ServeContent`, which handles `HEAD`, `Range` (206, or 416 outside the file), `If-Modified-Since` and `If-None-Match`:

- `Last-Modified` is the file's modification time. `ETag` is a strong tag of its content's SHA-256, in hex.
- `Cache-Control: no-cache`, so a client revalidates each time and gets a `304` while nothing changed.
- `Content-Type` by extension, case-insensitively: `.json` is `application/json`; `.md` is `text/markdown; charset=utf-8`; `.txt`, `.log`, `.yml` and `.yaml` are `text/plain; charset=utf-8`; anything else is `application/octet-stream`.
- `X-Content-Type-Options: nosniff`.

**A directory** is a `200`, `application/json`:

```json
{
  "path": "/leases",
  "items": [
    {"name": "x.json", "type": "file", "size": 412, "modified": "2026-11-24T17:00:00Z", "href": "/leases/x.json"},
    {"name": "old", "type": "directory", "modified": "2026-11-24T17:00:00Z", "href": "/leases/old/"}
  ]
}
```

- `path` is the URL path of the directory, without a trailing slash: the endpoint's path, then `/<rest>`; for an endpoint with path parameters, the path requested.
- `items` are sorted by name. `size` is a file's, in bytes; a directory has none. `modified` is RFC 3339, in UTC, to the second.
- `href` is the URL path to request the entry; a directory's ends in `/`. An endpoint with path parameters serves nothing below its path, so its entries have no `href`.
- The listing holds only what a request could be served: regular files and directories, and symlinks that resolve to one inside `state/`. Names starting with `.`, and names no request can spell (outside `[A-Za-z0-9._-]+`), are left out.
- It has an `ETag` of the listing's bytes, a strong tag of their SHA-256, and `Cache-Control: no-cache`. It answers `If-None-Match` naming that tag, or `*`, with `304` and no body. `HEAD` answers the headers alone.
- A listing holds at most 1000 entries. Beyond that it says `"truncated": true`; the key is absent otherwise.

## 15. NATS ingress

Systems that already publish to NATS JetStream trigger decree without an HTTP hop. An endpoint with a `nats:` source, in place of `path`, is a durable JetStream pull consumer: each message it fetches is handed to decree's socket as an `emit`, or a `reply`, through the same client and credit gate as HTTP ([§2](#2-architecture), [§4](#4-handling-a-request)). A message is fetched only when the machine has room for it, and acked only once decree owns it: decree answered with an `id`. A `status` or `read` endpoint with a `nats:` source instead answers plain NATS requests (Requests, below). With these, NATS alone covers what HTTP does: start work, follow it ([§16](#16-nats-egress)), answer it, ask about it, and read state.

### Config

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
    message:
      machine: fulfil
      params:
        region: { from: subject_token, index: 1, pattern: '^[a-z]{2}-[a-z]+$' }

  - nats: { stream: REPLIES, consumer: decree-replies, subject: decree.reply.deploy }
    action: reply
```

A NATS `emit` endpoint's message is `message: { machine, params }`, as an HTTP one's.

| Key | Default | Meaning |
| --- | --- | --- |
| `nats.url` | | Required when any endpoint has a `nats:` source. The server, or a comma-separated list: `nats://`, `tls://`, `ws://` or `wss://`. |
| `nats.creds_env` | | An environment variable holding a user credentials file's contents (its JWT and nkey seed). Not with `nkey_env`. |
| `nats.nkey_env` | | An environment variable holding a user nkey seed. Not with `creds_env`. |
| `nats.tls_ca` | | A PEM file of the CAs that sign the server's certificate, relative to the config file. |
| `nats.name` | `decree-go` | The connection's name, as the server shows it. |
| `endpoints[].nats.subject` (`status`, `read`) | | The only key of a request endpoint's source: the concrete subject it answers requests on (Requests, below). |
| `endpoints[].nats.stream` | | The JetStream stream, which must exist; decree-go does not create it. No whitespace, `.`, `*`, `>` or path separator, and short enough for the idempotency key below. |
| `endpoints[].nats.consumer` | | The durable pull consumer, created when missing, with explicit acks and `subject` as its filter. An existing one keeps its other settings (`AckWait`, `MaxAckPending`, …), and its filter subject is set to `subject` when it differs. |
| `endpoints[].nats.subject` | | The filter subject. A `reply` endpoint's has no wildcard. |
| `endpoints[].nats.dead_letter` | none | A concrete subject a message decree refuses (`-32602`) is published to, before it is termed. |
| `message.params.<key>` | | A literal, as for HTTP, or `{ from: subject_token, index: <n>, pattern: <regexp> }`: the subject's token `n`, from 0. |

**Validation** (`decree-go -check` and every reload, beside [§3](#3-configuration-decree-goyml)'s steps 4 and 5):

- an endpoint has `path` or `nats`, never both; a NATS endpoint takes no `secret_env`, `patterns` or `body`, and its `action` is `emit` (with `message`), `reply` (with neither `message` nor `reply`: its payload carries them), `status` (with no `status`: its payload carries the id) or `read` (with `read`, whose `path` has no placeholders);
- an `emit` or `reply` endpoint's source has `stream` and `consumer`; a `status` or `read` endpoint's has neither, nor `dead_letter`: `subject` alone, a concrete subject (no wildcard), which no other request endpoint answers;
- a `nats:` block with a `url` exists whenever a NATS endpoint does; `creds_env` and `nkey_env` are not both set, and the one set names a set, non-blank variable; `tls_ca` is readable;
- `stream`, `consumer` and `subject` are set and well formed; no two endpoints share a stream and consumer; `dead_letter` is a concrete subject;
- a `reply` endpoint's subject has no wildcard, so each machine's replies have their own subject and their own publish permission;
- a param `from: subject_token` declares a `pattern`, which compiles, and an `index` within the subject; `{{name}}` placeholders are an error (there is no path);
- each error names the endpoint as `nats:<stream>/<consumer>`, or, for a `status` or `read` endpoint (no stream or consumer), as `nats:<subject>`.

The NATS server is not reached by `-check`.

### Flow

- **One durable pull consumer per endpoint**, created if missing.
- **Credits first.** Before each fetch the endpoint takes, from the machine's credit gate ([§4](#4-handling-a-request)), as many credits as it holds at that moment (at most 256), and fetches at most that many messages that are already there (`FetchNoWait`); credits not used are given back at once. Every front door draws from the one count, so two NATS endpoints and HTTP feeding one machine never exceed its credits between them. With no credit, nothing is fetched until a `credits` notification raises the count. A machine without a `queue` bound is bounded by `limits.max_in_flight`, as for HTTP; a `reply` endpoint, which takes no credit, by `limits.max_in_flight` replies in flight. The consumer's `MaxAckPending` is a safety net, not the control.
- **Idle.** A fetch that finds nothing is followed by a wait of 50 ms, doubling to 1 s while the stream stays empty, so no credit is held while waiting.
- **Emit.** Each message is emitted with its data as the message body, unchanged (it must be UTF-8), the endpoint's machine, and its params: literals as configured, subject tokens checked and converted to their data's type per message. It is acked (and the ack confirmed by the server) when decree answers `{ id }`, `duplicate` included.
- **Concurrency.** Each fetched message is handled on its own, so up to the credits taken are in flight at once.

### Idempotency

- `idempotency_key` is `nats:<stream>:<Nats-Msg-Id>` when that header is present and non-empty, else `nats:<stream>:<stream sequence>`.
- A `Nats-Msg-Id` that would push the key past 255 bytes, or that holds a character outside printable ASCII (space to `~`), is replaced by its SHA-256 in hex.
- So a redelivery after a lost ack carries the key of its first delivery: decree queues it once, answers `duplicate`, and it is acked.

### Errors

| decree's answer | The message |
| --- | --- |
| `{ id }`, or `{ id, duplicate: true }` | Acked. |
| `-32001` Queue full | Not acked. decree-go sends `InProgress` at once and every third of the consumer's `AckWait` while it waits for the machine's credits to rise, then emits it again; when they have not risen within `AckWait`, `NakWithDelay` (1 s). On shutdown it is nakked. |
| `-32602` Invalid params, a subject token outside its pattern or not of its data's type, or a body that is not UTF-8 | Published to `dead_letter`, with its headers, when one is set, then `Term`ed, and logged as an error with decree's message (or why it was refused). If the dead-letter publish fails, it is nakked with backoff instead, so it is not lost. |
| `-32603`, any other error, the socket down, or no answer within 10 s | `Nak` with backoff (100 ms, doubling with each delivery to 5 s), and the endpoint fetches nothing for as long; nothing is fetched while the socket is down or not ready, nor while NATS is disconnected. A call with no answer may have been queued: its redelivery has the same idempotency key. |

### Params from subject tokens

A subject token is input from whoever may publish to the subject. It reaches decree only as a JSON value of `emit`'s params, as a path parameter does ([§10](#10-security)), and only after it fully matches its `pattern` (anchored automatically, Go RE2) and converts to its data's type, as `decree emit --param` converts it. So a param taken from a subject token must declare a `pattern`: validation rejects one without. A token that does not match, or does not convert, is treated as `-32602`: nothing is sent, and the message goes to `dead_letter` or is termed. The token is never logged.

### Trace context

The message's `traceparent` and `tracestate` headers, when they are valid W3C Trace Context, become the `emit`'s or `reply`'s trace context, as an HTTP request's do.

### Replies

A `reply` endpoint takes a NATS source with a concrete subject (for example `decree.reply.deploy`). Its payload is a JSON object, `{ "to": "<wait id>", "event": "<option>", "note": "…" }`: `to` and `event` non-empty strings, `note` an optional string, nothing else. A payload of any other shape is a `-32602`, without reaching decree.

- A reply is acked once decree answers `{ id }`.
- Replies take no idempotency key, and no credit.
- On `-32602`, a redelivered message (`NumDelivered > 1`) is `Term`ed and logged at info, because its first delivery most likely landed (and decree refuses a second reply to one wait); a first delivery is logged as an error and goes to `dead_letter` when one is set, then is termed.
- `-32603`, the socket down, or no answer: as for `emit`.

### Requests

A `status` or `read` endpoint may take a `nats:` source holding only `subject`. It is plain NATS request-reply, with no stream or consumer, and no credit: a request runs no work. Keep a request subject outside every stream's subjects (egress's `<subject_prefix>.runs.>` included, so not `decree.runs.get`): a stream stores a request published to its subjects and answers it with its own publish ack, which the requester takes for the reply.

```yaml
endpoints:
  - nats: { subject: decree.status }
    action: status
  - nats: { subject: decree.read.leases }
    action: read
    read: { machine: gpu_lease, path: status/leases }
```

- **Service.** decree-go serves these as one NATS service (the services API, `github.com/nats-io/nats.go/micro`) named `decree-go`, version `1.0.0`, with one service endpoint per configured endpoint: named after its subject (each character outside `[A-Za-z0-9_-]` written as `_`), on that subject, in the default queue group, with metadata `{"action": "status"}` or `{"action": "read"}`. So `nats micro ls` finds it, and `$SRV.PING`, `$SRV.INFO.decree-go` and `$SRV.STATS.decree-go` describe it. It runs on the ingress's NATS connection, and only while the config has a request endpoint.
- **Requests.** The payload is one JSON object; any other payload (not JSON, not an object, another key, a value that is not a string, or more after it) is a `400`:
  - `status`: `{ "id": "<run id>" }`. The id goes in the payload, not the subject, because a run id contains a `.`. It must match `[A-Za-z0-9._-]{1,128}`, the default pattern of a `status` endpoint's path parameter; otherwise `400`.
  - `read`: `{ "path": "<rest>" }`, or `{}`. `path` is optional, and is the `<rest>` below `read.path` of [§14](#14-reading-a-machines-state), with one trailing `/` ignored: its segments follow §14's rules (each `[A-Za-z0-9._-]+`, none starting with `.`), else `400`.
- **Replies.**
  - `status`: the same JSON as over HTTP, `decree status <id> --format json`'s output unchanged, with `Content-Type: application/json`.
  - `read`, a file: its bytes, with `Content-Type` (by extension, as in [§14](#14-reading-a-machines-state)), `ETag` (a strong tag of its SHA-256) and `Last-Modified` (in HTTP date form) headers.
  - `read`, a directory: the §14 listing, with `Content-Type: application/json` and an `ETag` of its bytes. As there is no URL, its `path` is the request's `path` (`""` at `read.path` itself), and each entry's `href` is the `path` to request it, a directory's ending in `/`.
- **Errors** use the services API's headers, `Nats-Service-Error` (a description) and `Nats-Service-Error-Code`, with the HTTP code that means the same thing, and no payload:
  - `400`: a bad payload or segment;
  - `404`: no such run (decree's documented unknown-run error, as over HTTP) or file (missing, outside `state/`, a dotfile, or neither a file nor a directory);
  - `413`: a reply larger than the server's `max_payload`, a file's bytes with their headers;
  - `500`: `decree status` failed or did not answer within 10 s, or the state could not be read; the reason is logged with the endpoint.
- The containment rules of [§14](#14-reading-a-machines-state) apply unchanged: nothing outside `.decree/machines/<machine>/state/` is served, after symlinks.
- Requests to one service endpoint are answered one at a time, in order; a deployment that needs more runs more decree-go instances, which share each subject's queue group.
- **Reload.** The service's endpoints follow a valid reload ([§8](#8-reloading-the-config)): a changed `read` applies to the next request; when the set of request subjects or their actions changes, the service is stopped and started again with the new endpoints (its id changes), and it stops when no request endpoint is left. As for consumers, NATS request endpoints added to a config that started without a `nats:` block start on restart.

### NATS only

A config with NATS endpoints and no HTTP endpoints is valid, and needs no bearer secret. decree-go then serves only `/healthz` (and `/openapi.json` when on, listing no NATS endpoint) on `listen`, which can stay on localhost for the container's health check.

### Reload and shutdown

- **Reload.** A valid reload ([§8](#8-reloading-the-config)) starts consumers for added NATS `emit` and `reply` endpoints (the service's request endpoints follow as Requests says), stops those of removed ones (they stop fetching; what they have in flight finishes), and applies changed params, patterns and machines without stopping the consumer. An endpoint whose `nats` source or `action` changed is stopped and started again. A change to the `nats:` connection block applies only on restart, with a warning, as for `listen`; NATS endpoints added to a config that started without a `nats:` block start on restart, with a warning.
- **Shutdown.** On SIGTERM or SIGINT, decree-go stops fetching and stops the NATS service (its subscriptions drain), while HTTP finishes its requests; it waits for the emits and replies already sent (up to 10 s, the socket's call timeout) and acks those that got an id; a message held for credits is nakked. It then closes the NATS connection, stops the daemon when it supervises one, and exits. JetStream redelivers anything left unacked, and its idempotency key queues it once.

### Health and logs

- `/healthz` lists the NATS connection, `"nats": {"connected", "since"}`, as a dependency: not connected after the grace period is a `503` ([§7](#7-health-and-openapi)). The connection retries for as long as decree-go runs, so a NATS server that comes up later is joined.
- Records name the endpoint's `stream` and `consumer`, never a subject token, a header value or a body, as [§9](#9-logging-and-tracing) names the route pattern and never the path: a start and stop per endpoint, `queued` with the `message_id`, each nak, term and dead letter with the reason, and the connection's changes, with the URL's user info left out. A refusal is logged with decree's message, which may name what decree refused, such as a wait id.

### Security

decree-go takes no bearer secret for a NATS endpoint: **the NATS account's publish permissions are the only guard on who may send to an ingress, reply or request subject.** A message on an ingress subject is an instruction to the machine it feeds ([§10](#10-security)), and a reply is often a person's approval. A request to a `status` or `read` subject is answered with what the same endpoint over HTTP answers behind its own secret. So give the decree-go user subscribe and JetStream API access only for its consumers, subscribe on its request subjects and `$SRV.>`, and publish for its replies; grant publish on each reply subject only to the one service that may answer it, and on each request subject only to the services that may read it; the README shows such permission blocks. The credentials come only from the environment (`creds_env` or `nkey_env`), never from the file.

## 16. NATS egress

Besides answering one run's status when asked (a `status` endpoint, [§4](#4-handling-a-request)), decree-go can publish every run event to JetStream, so any service can follow runs as they happen: a caller that queued a message learns when its run finished, and how. The events come only from decree's socket (`events.subscribe`, decree's `docs/reference/socket.md`), never from reading `runs/`. As a change-data-capture relay does, decree-go keeps a cursor of what JetStream acknowledged, in JetStream KV, so a restart loses nothing; and it gives each message an id JetStream's duplicate window uses, so the events a resubscribe replays are not stored twice.

### Config

```yaml
nats:
  url: nats://nats:4222
  egress:
    project: shop          # required: the KV key and ce-source
    subject_prefix: decree # default
    machines: [fulfil]     # optional; every machine when absent
```

| Key | Default | Meaning |
| --- | --- | --- |
| `nats.egress.project` | | Required. The project's name: the key of its cursor in the KV bucket and each event's `ce-source`. Letters, digits and `-/_=.`, not opening or closing with `.` (a KV key). |
| `nats.egress.subject_prefix` | `decree` | The subjects' first tokens. A concrete subject: no wildcard, no empty token. |
| `nats.egress.machines` | every machine | Publish only the events of runs whose root run's machine is one of these. Each must be a machine of the project (a config error otherwise, as for an endpoint's machine), named once. |

Egress uses the `nats:` block's `url` and credentials. A config may have egress without any NATS endpoint.

### Subjects, headers and payload

- **Subject.** decree-go subscribes with `machines` when it is set, else to every machine's events. Each `event` notification is published to `<subject_prefix>.runs.<machine>.<run>.<event type>`:
  - `<machine>` is the notification's `machine`, the root run's machine, so a child run's events are under its parent's machine;
  - `<run>` is the run id with each `.` written as `_`: a run id never holds `_`, so the mapping is reversible, and the id stays one subject token. `20261205T060511.812166Z-611573` is `20261205T060511_812166Z-611573`.
  - So a service follows one run with `decree.runs.*.<run>.>`, a machine's runs with `decree.runs.fulfil.>`, and every finished run with `decree.runs.*.*.run_finished`.
- **Headers**, CloudEvents' NATS binding in binary mode:
  - `Nats-Msg-Id: <run>:<seq>`, the run id unencoded and the event's `seq`;
  - `ce-specversion: 1.0`, `ce-id: <run>:<seq>`, `ce-source: <project>`, `ce-type: decree.<event type>`, `ce-subject: <run>` (unencoded), `ce-time:` the event's `ts`.
- **Payload.** The event exactly as decree wrote it to the run's `events.jsonl`, one JSON object (decree's `schema/v1/events.schema.json`).
- An event that cannot be published (no `seq` or `ts`, a run, machine or type that cannot be a subject token, or too large for the server) is logged as an error and skipped.

### Stream

decree-go does not create the stream: its retention, limits, replicas and duplicate window are the operator's. At start, decree-go waits for NATS (at most 10 s) and fails, naming the subject, when no stream's subjects cover `<subject_prefix>.runs.>` (a stream of `decree.runs.>`, `decree.>` or `>` covers it; one of `decree.runs.fulfil.>` does not); it fails too when NATS cannot be reached in that time, since it cannot check. Either is a non-zero exit before decree-go listens.

### Cursor

- Events are published one at a time, in the order the socket sends them, so each run's events reach the stream in `seq` order. A publish is tried again with backoff (100 ms, doubling to 5 s) until JetStream acknowledges it; the next event waits.
- Once JetStream acknowledges a publish, that event's cursor is the latest. Before the first event, the first subscribe's result is the cursor.
- The cursor is stored in the KV bucket `DECREE_GO_CURSORS` (created if missing: it is decree-go's own state, not the operator's) under the key `<project>`, at most once a second when it changed, and on shutdown.
- On start, and on every reconnect to the socket (with backoff, 100 ms doubling to 5 s), decree-go subscribes with `after` set to the stored cursor; with none stored, without `after`, from now.

### Guarantees

- **At least once.** decree replays every event from the cursor on, and the cursor never passes an event JetStream has not acknowledged, so no event is lost while decree keeps its run. A replay repeats events near the cursor, and a crash repeats those published after the last store.
- **Once, within the duplicate window.** JetStream drops a message whose `Nats-Msg-Id` it stored within the stream's duplicate window (`duplicate_window`, 2 minutes by default), so a consumer sees each event once when the repeat comes within it. A repeat after it (decree-go down for longer, then replaying) is stored again: **a consumer that must see each event once dedupes by `ce-id`**.
- **Order.** Each run's events in `seq` order; different runs interleave as decree sent them.

### Recovery

- **Overflow.** A subscription that falls more than 1024 notifications behind (a slow or unreachable NATS) gets `events.overflow { cursor }`, and ends. Every event before it was published, so its cursor becomes decree-go's, and decree-go subscribes again from it at once, on a new connection; the replay sends the rest.
- **Truncated.** When the subscribe's result says `truncated: true`, pruning removed events past the cursor before they were published: decree-go logs a warning that events may be missing, and goes on.

### Isolation

Egress uses its own connection to decree's socket and its own NATS connection, named `<nats.name>-egress` (`decree-go-egress` by default), so a slow or broken egress never delays ingress or HTTP: while its publishes wait, the socket's other connection, the credit gate, the NATS endpoints and HTTP answer as usual, and the daemon buffers its events until the overflow.

### Reload and shutdown

- `nats.egress` applies only on restart, with a warning naming `nats.egress`, as for `listen`.
- On SIGTERM or SIGINT egress stops publishing (an event whose publish was not acknowledged is replayed after the restart), stores the cursor, and closes its NATS connection.

### Logs

Records carry `"component": "nats_egress"`: each subscribe with its `after` and the result's cursor, a failed publish (once until one succeeds) with the subject, an overflow, a truncated replay, a failed store, and the connection's changes, with the URL's user info left out.

### Security

The egress's NATS user publishes to `<subject_prefix>.runs.>` and reads and writes the `DECREE_GO_CURSORS` bucket (`$KV.DECREE_GO_CURSORS.>` and the JetStream API for it, and creating it once). An event holds what the run's scripts and decisions put in it (states, events, notes, a model's reasons): grant subscribe on `<subject_prefix>.runs.>` only to services trusted with the project's run history.

## 17. MCP

An agent without a shell, or without access to the project, starts decree work, follows it, and answers a run that waits for it, through the [Model Context Protocol](https://modelcontextprotocol.io). decree-go serves it on its own HTTP server, behind the same TLS proxy, with the official Go SDK (`github.com/modelcontextprotocol/go-sdk`). Nothing new reaches decree: every write goes through the socket and its credit gate ([§4](#4-handling-a-request)), every read is a `decree status` or a file read, and decree-go writes nothing into `.decree/`.

### Config

```yaml
mcp:
  path: /mcp                       # default
  secret_env: DECREE_GO_MCP_SECRET # default
  reply_machines: [review]         # empty by default
```

| Key | Default | Meaning |
| --- | --- | --- |
| `mcp` | none | The MCP endpoint is served only when the block is present; `mcp: {}` serves it with the defaults. Adding or removing it takes effect only on restart, with a warning naming `mcp`. |
| `mcp.path` | `/mcp` | Where it is served: `POST`, `GET` and `DELETE` (the Streamable HTTP transport). Step 1's shape, without `{name}` parameters; it must not conflict with an endpoint's routes, and is neither `/healthz` nor `/openapi.json` nor under either. A change takes effect only on restart, with a warning naming `mcp.path`. |
| `mcp.secret_env` | `DECREE_GO_MCP_SECRET` | The variable holding its bearer secret, checked as step 6 checks every secret. A reload reads it again. |
| `mcp.reply_machines` | `[]` | The machines whose waiting runs a `reply_<machine>` tool answers (Tools, below). Each a machine of the project (step 4), named once. |

**Validation** (`decree-go -check` and every reload) also checks the tool names: one per endpoint offered as a tool, `run_status`, and one per reply machine, each made only of `[A-Za-z0-9_-]`, at most 128 characters, and unique. Two that collide are a config error naming both. Errors name the block as `mcp`.

### Transport and auth

- **Streamable HTTP**, stateful: a client initializes a session (its `Mcp-Session-Id`), sends requests with `POST`, holds a `GET` stream for notifications, and ends the session with `DELETE`. A session with no request for an hour is closed; a client that waits longer pings.
- **The order of [§4](#4-handling-a-request)** applies to every HTTP request to `mcp.path`, as to an endpoint: route (another method is a `405` with `Allow: GET, HEAD, POST, DELETE`, a path below it a `404`, both charged to the failure budget); then `Authorization: Bearer <secret>` (missing or wrong: `401` with `WWW-Authenticate: Bearer`, charged to the failure budget); then `rate_max` (a `429` with `Retry-After` when spent). Each HTTP request spends one: a `GET` stream once, however long it stays open.
- **Size.** A request's body is capped at `6 × max_body_bytes + 64 KiB`, for the largest `max_body_bytes` among the global one and the `emit` tools' endpoints: the JSON of a body that long with every byte escaped. A tool's `body` is held to its endpoint's `max_body_bytes` itself, and a reply's `note` to the global one.
- The SDK's own DNS-rebinding check (a `Host` other than localhost on a localhost connection) is off: behind a TLS proxy every request has the proxy's `Host`, and the bearer secret is the guard. OAuth is out of scope, as for HTTP.

### Tools

Every tool answers a result whose text is JSON and whose `structuredContent` is the same object, or a **tool error** (`isError: true`) whose text says what to do and whose `structuredContent` is `{ "error": "<text>", "code": <code>, "retry": <bool> }`:

- `code: -32001`, `retry: true`: try again later. Nothing was queued: the queue is full or the credit gate is empty, decree is not connected (no daemon), decree failed (`-32603`), or `decree status` failed. A call with no answer within 10 s may have been queued: its text says to call again with the same `idempotency_key`.
- `code: -32602`, `retry: false`: do not call again with the same arguments. The arguments failed the tool's input schema or a conversion, before anything reached decree; or decree refused the call (`-32602`), with decree's message.

**Which endpoints are tools.** Each HTTP `emit` or `read` endpoint that says `mcp: true` (a NATS endpoint has no path, and no tool). None is by default, whatever its `secret_env`. **Anyone holding the MCP secret can use an endpoint that sets `mcp: true`, even one that has its own secret.** When the `mcp:` block is there and no endpoint is offered, decree-go logs a warning at start and after a reload; `run_status`, the reply tools and the resources are served all the same.

> **Breaking change** since decree-go for decree 0.6.3: every HTTP `emit` endpoint used to be a tool. Now none is until it says `mcp: true`, so **after an upgrade an agent's existing emit tools disappear** until you add `mcp: true` to each endpoint it should keep.

**Descriptions** open with the machine's own `description`, from its `machine.yml`, and a path parameter has the `description` of each `data` entry it fills, for a decree newer than 0.6.3, whose `data` entries take one; without one, a generic text.

**One tool per `emit` endpoint offered.** It may do no more than its endpoint does over HTTP: the endpoint's config is still the only thing that sets params ([§10](#10-security)).

- **Name:** the endpoint's path, each character outside `[A-Za-z0-9_-]` (`/`, `{`, `}`, `.`) written as `_`, and `_` trimmed from both ends: `/notify` is `notify`, `/notify/{title}` is `notify__title`. The description names the path and the machine, and says that a call that times out may have queued the message.
- **Input schema** (an object, no other properties):
  - **One property per path parameter, each required.** A parameter that is a param's whole value (`rounds: "{{rounds}}"`) is typed from that param's `data` (`int` as `integer`, `number`, `bool` as `boolean`; when such params disagree, `string`), so a JSON value of the wrong type is rejected by the schema. Any other parameter is a `string` with the endpoint's pattern and `maxLength: 200`.
  - **`body`**, a string: required when the endpoint's `body` is `required`, optional when `optional`, absent when `none`.
  - **`idempotency_key`**, an optional string of printable ASCII, short enough for its prefix.
- **A call** is handled as an HTTP request from step 4 on: each parameter's text (a typed value as its decimal or `true`/`false`) must match its pattern and be at most 200 bytes; the params are built as HTTP builds them, literals fixed and placeholders filled, each converted to its data's type; the body follows the endpoint's `body` rule, `max_body_bytes` and UTF-8, and a non-empty one gets a trailing newline. `idempotency_key` is sent as `mcp:<endpoint path>:<key>`, its own namespace beside `http:` and `nats:`. The `traceparent` and `tracestate` of the HTTP request that carried the call are passed on when valid. It draws from the same credit gate as HTTP and NATS, within 10 s, and is not cut short by the client going away.
- **Result:** `{ "id", "machine" }`, the run id decree answered (a duplicate answers the first id).

**One tool per `read` endpoint offered**, marked read-only (`readOnlyHint`), named as an `emit` endpoint's is. It answers what the endpoint serves, by the rules of [§14](#14-reading-a-machines-state): nothing outside the machine's `state/` folder, no dotfile.

- **Input schema:** each path parameter, a required `string` with its pattern; or, for an endpoint without any, an optional `path`, what to read below `read.path`, with one trailing `/` ignored.
- **Result, a file:** `{ "path", "content_type", "size", "modified", "text" }`, or `base64` in place of `text` when it is not UTF-8. A file over 1 MiB is a `-32602`.
- **Result, a directory:** the §14 listing. Its `path` is the call's, and each entry's `href` the `path` that reads it, absent for an endpoint with path parameters.
- **A file that is not there** is a `-32602`, `not found`, whose text says the machine may write it later. A failure to read is a `-32001`, its reason logged without the file's name.

**`run_status { id }`**, always offered, needing no `status` endpoint: one run's status, what `decree status --format json -- <id>` prints, unchanged, as a `status` endpoint answers it ([§4](#4-handling-a-request)). `id` matches `[A-Za-z0-9._-]{1,128}`. A message still queued has a second text after the JSON: that it is queued, its position, whether a person must act first, not to queue it again, and to check again later. An unknown run is a `-32602` tool error, `no such run`; a failure a `-32001`, its reason logged.

**`reply_<machine> { to, event, note? }`**, one for each machine in `mcp.reply_machines`, and none by default. A `reply` state is often a person's approval, and nothing in decree stops a model from answering it: **this list is the only guard**, and each tool answers only runs of its machine.

- `to` is a run id (`^[0-9]{8}T[0-9]{6}\.[0-9]{6}Z-[0-9a-f]{6}$`), never a wait id: decree's socket `reply` to a run id answers its current wait, and `decree status` takes a run id only.
- **Before the socket's `reply`,** decree-go runs `decree status --format json -- <to>`, read-only, and goes on only when the run's own top-level `machine` is `<machine>`, whether or not it has a parent. An unknown run and a run of another machine are the same `-32602` tool error, `<to> is not a run of machine <machine>`, so one tool tells nothing of another machine's runs; nothing is sent. A run of `<machine>` still queued is a `-32001`: it does not wait for a reply yet. A failure to run `decree` is a `-32001`, its reason logged.
- `event` and `note` go to the socket's `reply` unchanged (an empty note sends none); decree validates them, and its `-32602` (not waiting, an event it does not accept, already replied) is a `-32602` tool error with decree's message. A reply takes no credit.
- **Result:** `{ "id", "to", "event" }`.

### Resources

- **`decree://attention/<name>`**: each file directly in `.decree/attention/` — a run that failed, was interrupted, or waits for a reply, and the question it asks (decree's `attention.schema.json` frontmatter and its body) — listed by `resources/list` as the folder holds them, read-only, with the `Content-Type` of [§14](#14-reading-a-machines-state) (`text/markdown` for `.md`). A name outside `[A-Za-z0-9._-]+`, a dotfile, a symlink out of the folder, anything not a regular file, and a file over 1 MiB are not served.
- **`decree://runs/<id>`** (a resource template): the run's status, as `run_status` answers it, `application/json`. An unknown run is MCP's resource-not-found error.
- **Subscriptions.** A client may subscribe to a run's resource, and only to one: it is sent `notifications/resources/updated` for that URI on each event of that run. The events come from decree-go's own `events.subscribe` on decree's socket, on a connection of its own, which works whether or not NATS egress is configured: from now at start, and, after the connection drops (dialled again with backoff, 100 ms doubling to 5 s) or an `events.overflow`, from the last event seen. So a client hears when a run it started finishes (`run_finished`), then reads the resource.

### Reload

The tools follow a valid reload ([§8](#8-reloading-the-config)), as the endpoints they come from do: a tool is added for an added endpoint or reply machine, removed for a removed one, and replaced when its schema or description changed, and each session is sent `notifications/tools/list_changed` only when the list changed. A reload reads `mcp.secret_env` again. `mcp.path`, and adding or removing the `mcp` block, take effect only on restart, with a warning naming the key; the endpoint keeps serving at the startup path meanwhile.

### Logs

One record per tool call, `MCP tool call`, with the tool, the code answered (`0` for a result), `duration_ms` and the `message_id` of a queued message or reply, never an argument: so never a body, a note, a key, a parameter value or a run id. The HTTP requests to `mcp.path` are logged as any request, with the route `mcp.path`. The SDK's own records, which name resource URIs, are not written.

### Security

- **The MCP secret reaches the machine of every endpoint offered as a tool,** one with its own `secret_env` included; none is offered without `mcp: true`: give it its own variable, and treat it as the most powerful of them. It never answers a run unless `reply_machines` names the run's machine.
- **A model can answer an approval** only through a `reply_<machine>` tool, and only for the machines listed: leave `reply_machines` empty unless a model may answer every run of each machine listed.
- **Read-only beside that:** `run_status` and the run resources run `decree status`, as a `status` endpoint does; the attention resources and the `read` tools read files. A run's events and an attention file hold what its scripts and decisions put in them, so the MCP secret is also a read secret.
- **Nothing is written** into `.decree/`; every write goes through the socket.
