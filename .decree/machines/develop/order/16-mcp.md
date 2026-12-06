---
machine: develop
---
# 16: MCP

## Overview

An agent without a shell, or without access to the project, should be able to start decree work, follow it, and answer a run that waits for it, through the Model Context Protocol. decree-go already has everything needed: typed params from each machine's `data` (as the OpenAPI document uses), the socket client and credit gate (order 12), and the socket's event stream (`events.subscribe`, as order 14 uses it). This order exposes them as MCP tools and resources, on the HTTP server decree-go already runs.

Prior art:

- the MCP specification: tools, resources and resource subscriptions, and the Streamable HTTP transport;
- the official Go SDK, `github.com/modelcontextprotocol/go-sdk`;
- decree-go's own OpenAPI generator, for input schemas.

## Outcome

- **Config.**

  ```yaml
  mcp:
    path: /mcp
    secret_env: DECREE_GO_MCP_SECRET
    reply_machines: [review]   # empty by default
  ```

- **Transport.** The MCP server uses Streamable HTTP at `mcp.path`, on decree-go's HTTP server, behind the same TLS proxy.
  - A bearer secret is required (`secret_env`).
  - The per-endpoint rate budgets apply, in the order SPEC §4 gives.
  - OAuth is out of scope, as for HTTP.
- **Tools.**
  - **One tool per configured `emit` endpoint.** Its input schema is the machine's typed params, built as the OpenAPI document builds them. It draws from the same credit gate as HTTP and NATS, and answers with the run id, or with a tool error that says whether to retry later (`-32001`, no daemon) or not at all (`-32602`).
  - **`run_status { id }`** returns the run's status, as a `status` endpoint does (order 15). It is always offered, needing no `status` endpoint in the config.
  - **`reply_<machine> { to, event, note? }`** exists only for machines listed in `mcp.reply_machines`; there are none by default. A `reply` state is often a person's approval, and nothing in decree stops a model from answering it, so this list is the only guard. SPEC.md and the README say so.
  - Each emit tool's description says that a call that times out may have queued the message.
- **Resources.**
  - Each file in `.decree/attention/`: what is waiting and the question it asks, read-only.
  - Each run's status, at `decree://runs/<id>`.
  - Subscribing to a run's resource sends an update for each event of that run, so a client hears when a run it started finishes. The events come from decree-go's own `events.subscribe` on the socket, which works whether or not NATS egress is configured.
- **Reload.** The tools follow a config reload, as the endpoints they come from do, and the client is told the tool list changed. A change to `mcp.path` applies only on restart, with a warning.
- **Docs.** SPEC.md gains a section on MCP: config, tools, resources, auth and the reply allowlist. The README shows a client configuration. `decree-go.schema.json` and SPEC §13 match.

## Constraints

- New dependency: `github.com/modelcontextprotocol/go-sdk` only.
- MCP writes go through the socket like every other write. decree-go writes nothing into `.decree/`.
- HTTP and NATS endpoints behave exactly as after order 15.
- Tests use the SDK's in-memory or `httptest` transport and order 12's stub daemon. They cover each tool, the auth and budget order, the reply allowlist, and a resource update on a run event.
- If SPEC.md and this order disagree in a way you cannot settle, write the question to `STOP` in the run directory and end without further changes.
- The gate passes: `gofmt -l .` lists nothing, and `go vet ./...` and `go test -race ./...` pass.
- Print the evidence for each acceptance criterion at the end of your reply.

## Acceptance Criteria

- **Given** two `emit` endpoints and `reply_machines: [review]`
  **When** an authenticated client lists tools
  **Then** it sees one tool per endpoint with its params' schema, `run_status`, and `reply_review`, and no other reply tool

- **Given** an emit tool
  **When** it is called with valid params, and with a param of the wrong type
  **Then** the first returns a run id that the stub queued, and the second is rejected before reaching the stub

- **Given** a machine whose queue is full
  **When** its tool is called
  **Then** the result is a tool error that says to retry later, and nothing is queued

- **Given** a request to the MCP path without the secret
  **When** it arrives
  **Then** it is 401, charged to the failure budget

- **Given** a client subscribed to `decree://runs/<id>`
  **When** the stub sends that run's `run_finished` event
  **Then** the client receives a resource update for it
