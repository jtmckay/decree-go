---
machine: develop
---
# 17: Packaging and end-to-end: HTTP, NATS and MCP together

## Overview

Orders 12–16 are each tested against a stub daemon. This order proves the whole path against the real decree 0.6.3 and a real JetStream: nothing is lost, nothing runs twice, and a full queue holds work back instead of failing it. It also gives a deployment that can be copied.

Prior art: order 06's packaging and end-to-end test.

## Outcome

- **Compose example.** `example/compose.yml` runs three containers:
  - `nats`, with JetStream and a stream covering the ingress and egress subjects;
  - `decree`, running `decree install && decree daemon`;
  - `decree-go`, with HTTP, a NATS `emit` endpoint, a NATS reply endpoint, a NATS `status` endpoint, egress and MCP configured.

  `decree` and `decree-go` share `.decree/` on a local volume under one uid/gid. The example's machine sets `queue:`.
- **End-to-end test.** The test uses the real `decree` (0.6.3 or newer) and an in-process `nats-server`. It is skipped, saying why, when `decree` is not on `PATH`, like order 06's. It shows:
  - a message published to the ingress subject runs, and that run's events arrive on the egress subject in `seq` order, each once after dedupe by `Nats-Msg-Id`;
  - decree-go killed and restarted while messages are in flight loses none and queues none twice;
  - with the machine's `queue` full, ingress fetches nothing more, and it resumes when the queue drains;
  - **NATS only**, with no HTTP endpoint configured: a message published to the ingress subject starts a run that waits in a `reply` state; its `waiting` event, with `wait_id` and `options`, arrives on the egress subject; a reply published to the reply subject with that `wait_id` resumes it; its `run_finished` event arrives on the egress subject; and a request to the NATS `status` subject returns the run as finished;
  - an HTTP `emit`, and an MCP tool call, each start a run.
- **One container, if you want it.** The image keeps the daemon off, because the daemon runs the project's scripts with their own tools and the project read-write. The README shows the alternative: an image built `FROM ghcr.io/jtmckay/decree-go` that adds the project's tools, with `DECREE_GO_DAEMON=true` and the project mounted read-write. It also states the cost: the network-facing process then has write access to the project.
- **Docs.** The README's quick start uses the Compose example, and a second section shows a NATS-only deployment: the config, the subjects, and how a service follows a run and answers its wait. The README and SPEC.md state the decree requirement (≥ 0.6.3). CI's comment on the skipped end-to-end test still holds.

## Constraints

- No new dependency.
- Tests never reach the network.
- If SPEC.md and this order disagree in a way you cannot settle, write the question to `STOP` in the run directory and end without further changes.
- The gate passes: `gofmt -l .` lists nothing, and `go vet ./...` and `go test -race ./...` pass. The end-to-end test runs, not skipped, with decree 0.6.3 on `PATH`.
- Print the evidence for each acceptance criterion at the end of your reply.

## Acceptance Criteria

- **Given** decree 0.6.3 on `PATH`
  **When** `go test -race ./...` runs
  **Then** the end-to-end test runs and passes, and its log shows each case above

- **Given** 20 messages published while decree-go is killed after the 10th ack and restarted
  **When** the queue drains
  **Then** exactly 20 runs exist, one per message

- **Given** `example/compose.yml`
  **When** `docker compose config` runs
  **Then** it is valid, and `decree` and `decree-go` share the `.decree` volume and the same `user`
