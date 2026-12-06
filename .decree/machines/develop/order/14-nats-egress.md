---
machine: develop
---
# 14: NATS egress: run events on JetStream

## Overview

A caller has no way to learn how its run went: decree-go has no run-status endpoint (order 08 removed the built-in one). decree 0.6.3's socket streams every run event (`events.subscribe`, decree's `docs/reference/socket.md`):

- at least once, deduplicated by `(run, event.seq)`;
- with a cursor to replay from after a disconnect;
- with `events.overflow` when a client falls more than 1024 notifications behind;
- with `truncated: true` when pruning removed events past the cursor.

Publish those events to JetStream, so any service can follow runs, and a restart of decree-go loses nothing and publishes nothing twice.

Prior art:

- the transactional outbox and change-data-capture relays;
- JetStream's duplicate window keyed by `Nats-Msg-Id`;
- CloudEvents' NATS binding;
- JetStream KV for consumer offsets.

## Outcome

- **Config.**

  ```yaml
  nats:
    egress:
      project: shop          # required: the KV key and ce-source
      subject_prefix: decree # default
      machines: [fulfil]     # optional; every machine when absent
  ```

- **Subjects.** decree-go subscribes with `machines` when it is set, else to every machine's events. A machine named there that the project lacks is a config error. Each `event` notification is published to `<subject_prefix>.runs.<machine>.<run>.<event type>`.
  - `<machine>` is the notification's `machine`, the root run's machine.
  - `<run>` is the run id with each `.` written as `_`. A run id never holds `_`, so the mapping is reversible, and the id stays one subject token.
- **Headers and payload.**
  - `Nats-Msg-Id: <run>:<seq>`.
  - CloudEvents headers: `ce-id: <run>:<seq>`, `ce-source: <project>`, `ce-type: decree.<event type>`, `ce-subject: <run>` (unencoded), `ce-time` (the event's `ts`), `ce-specversion: 1.0`.
  - The payload is the event exactly as decree wrote it.
- **Stream.** decree-go does not create the stream. At start it fails, naming the subject, when no stream covers `<subject_prefix>.runs.>`.
- **Cursor.**
  - Once JetStream acknowledges a publish, that event's cursor is the latest.
  - It is stored in the KV bucket `DECREE_GO_CURSORS` (created if missing; it is decree-go's own state) under the key `<project>`, at most once a second and on shutdown.
  - On start or reconnect, decree-go subscribes with `after` set to the stored cursor.
- **Recovery.** On `events.overflow`, decree-go resubscribes from its cursor. On `truncated: true`, it logs a warning that events may be missing because they were pruned before publication.
- **Reload.** `nats.egress` applies only on restart, with a warning, as for `listen`.
- **Isolation.** Egress uses its own socket connection and its own NATS connection, so a slow or broken egress never delays ingress or HTTP.
- **Docs.** SPEC.md gains a section on egress: subjects, headers, cursor and guarantees. It says a consumer sees each event once only within the stream's duplicate window, at least 2 minutes (JetStream's default), and otherwise must dedupe by `ce-id`. The README shows a stream definition that covers the subjects.

## Constraints

- No new dependency beyond order 13's.
- decree-go never reads `runs/` to follow runs; events come only from the socket.
- Tests use an in-process `nats-server` with JetStream and order 12's stub daemon, extended to send `event`, `events.overflow` and `truncated`.
- If SPEC.md and this order disagree in a way you cannot settle, write the question to `STOP` in the run directory and end without further changes.
- The gate passes: `gofmt -l .` lists nothing, and `go vet ./...` and `go test -race ./...` pass.
- Print the evidence for each acceptance criterion at the end of your reply.

## Acceptance Criteria

- **Given** the stub sending three events of run `20261205T060511.812166Z-611573` on machine `fulfil`
  **When** egress publishes them
  **Then** they arrive on `decree.runs.fulfil.20261205T060511_812166Z-611573.<type>` in `seq` order, with `Nats-Msg-Id` and `ce-id` `<run>:<seq>` and `ce-subject` the unencoded run id

- **Given** decree-go stopped after publishing two events and restarted
  **When** it resubscribes
  **Then** it sends the stored cursor as `after`, and a stream consumer sees each event once

- **Given** the stub sending `events.overflow { cursor }`
  **When** egress receives it
  **Then** it subscribes again with that cursor as `after`

- **Given** no stream covering `decree.runs.>`
  **When** decree-go starts with egress configured
  **Then** it exits non-zero, naming the subject

- **Given** the egress NATS connection blocked
  **When** an HTTP or NATS `emit` arrives
  **Then** it is answered as usual

- **Given** `machines: [fulfil]`, and the stub sending events of a `fulfil` run and a `notify` run
  **When** egress runs
  **Then** its subscribe names `fulfil`, and only the `fulfil` run's events are published
