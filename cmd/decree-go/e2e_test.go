//go:build unix

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jtmckay/decree-go/internal/config"
)

// echoParamsMachine records the run's data, so the test sees the params
// decree-go queued, as decree typed them.
const echoParamsMachine = `# yaml-language-server: $schema=../../schema/v1/machine.schema.json
name: echo_params
description: Record the run's DECREE_DATA_* variables and its message.
initial: record
data:
  title:    { type: string, default: Untitled }
  priority: { type: string, default: low }
  count:    { type: int, default: 1 }
  rounds:   { type: int, default: 1 }
  colour:   { type: string, default: blue }
states:
  record: { invoke: record, transitions: { done: done } }
  done:   { final: true }
  failed: { final: true }
`

// recordScript writes DECREE_DATA_* to params.env and the message to
// message.md, in the project root.
const recordScript = `#!/bin/sh
set -e
env | grep '^DECREE_DATA_' | sort > "$DECREE_PROJECT_ROOT/params.env.tmp"
cp "$DECREE_MESSAGE" "$DECREE_PROJECT_ROOT/message.md"
mv "$DECREE_PROJECT_ROOT/params.env.tmp" "$DECREE_PROJECT_ROOT/params.env"
`

// approvalMachine waits in a reply state; its notify script records the
// wait id, and once approved it records the reply it received.
const approvalMachine = `# yaml-language-server: $schema=../../schema/v1/machine.schema.json
name: approval
description: Wait for an approval, then record the reply.
initial: ask
states:
  ask:
    invoke:
      reply:
        question: Approve?
        notify: notify
    transitions:
      approve: { target: approved, description: Go ahead. }
      reject:  { target: failed, description: Stop. }
  approved:
    invoke: record
    transitions: { done: done }
  done:   { final: true }
  failed: { final: true }
`

// notifyScript writes the wait id to wait_id, in the project root.
const notifyScript = `#!/bin/sh
set -e
printf '%s' "$DECREE_WAIT_ID" > "$DECREE_PROJECT_ROOT/wait_id.tmp"
mv "$DECREE_PROJECT_ROOT/wait_id.tmp" "$DECREE_PROJECT_ROOT/wait_id"
`

// recordReplyScript copies the reply the run received to received.md.
const recordReplyScript = `#!/bin/sh
set -e
cp "$DECREE_RECEIVED" "$DECREE_PROJECT_ROOT/received.md"
`

// limitedMachine runs one at a time and lets one message wait: its
// script blocks until the file release exists in the project root.
const limitedMachine = `# yaml-language-server: $schema=../../schema/v1/machine.schema.json
name: limited
description: One run at a time, one message waiting.
concurrency: 1
queue: 1
initial: hold
states:
  hold: { invoke: hold, transitions: { done: done } }
  done:   { final: true }
  failed: { final: true }
`

// holdScript waits for the file release, at most 60 s, and counts its
// runs in limited.log.
const holdScript = `#!/bin/sh
set -e
echo run >> "$DECREE_PROJECT_ROOT/limited.log"
n=0
while [ ! -e "$DECREE_PROJECT_ROOT/release" ] && [ "$n" -lt 600 ]; do sleep 0.1; n=$((n + 1)); done
`

// keyedMachine counts its runs in keyed.log.
const keyedMachine = `# yaml-language-server: $schema=../../schema/v1/machine.schema.json
name: keyed
description: Count the runs.
initial: count
states:
  count: { invoke: count, transitions: { done: done } }
  done:   { final: true }
  failed: { final: true }
`

const countScript = `#!/bin/sh
set -e
echo run >> "$DECREE_PROJECT_ROOT/keyed.log"
`

// wrapperScript logs each decree command line to calls.log beside it,
// then runs the real decree in its place.
const wrapperScript = `#!/bin/sh
printf '%s\n' "$*" >> "$(dirname "$0")/calls.log"
exec REAL_DECREE "$@"
`

const e2eConfig = `project: .
decree: WRAPPER
daemon: { enabled: true, interval: 1s }
endpoints:
  - path: /echo/{title}
    message:
      machine: echo_params
      params: { title: '{{title}}', priority: high, count: 3 }
  - path: /rounds/{rounds}
    message:
      machine: echo_params
      params: { rounds: '{{rounds}}' }
  - path: /limited
    body: optional
    message: { machine: limited }
  - path: /keyed
    message: { machine: keyed }
  - path: /start/approval
    body: none
    message: { machine: approval }
  - path: /approve/{wait_id}
    action: reply
    secret_env: DECREE_GO_APPROVE_SECRET
    patterns: { wait_id: '[A-Za-z0-9._-]{1,128}' }
    body: optional
    reply:
      to: '{{wait_id}}'
      event: approve
`

// E2ETimeout bounds the wait for the run to finish.
const E2ETimeout = 30 * time.Second

// TestEndToEnd is SPEC.md §12's end-to-end test, with the real decree
// 0.6.3 and its daemon, which decree-go supervises through a wrapper that
// logs every decree command line:
//
//   - a POST becomes a finished run whose script saw the configured params,
//     and no decree process ran for it: it went through the socket;
//   - rounds=2 reaches decree as the integer 2 with a body that looks like
//     frontmatter unchanged, for the endpoint's machine; rounds=two is a
//     400 naming rounds, and nothing is queued;
//   - one request sent twice with Idempotency-Key: k1 is two 202s with one
//     id, and one run;
//   - a machine with queue: 1 and one message waiting answers 503 with
//     Retry-After: 1, and nothing is queued;
//   - a run waiting in a reply state is approved through a reply endpoint
//     on its own secret (202), a second reply is 409 with decree's message,
//     and the run finishes.
func TestEndToEnd(t *testing.T) {
	decree, err := exec.LookPath("decree")
	if err != nil {
		fmt.Println("TestEndToEnd: skipped: decree is not on PATH; install decree 0.6.3 to run the end-to-end test")
		t.Skip("decree is not on PATH")
	}
	// The test may itself run inside a decree run (the gate): its
	// DECREE_* variables must reach neither `decree init` nor the daemon.
	for _, kv := range os.Environ() {
		if k, _, _ := strings.Cut(kv, "="); strings.HasPrefix(k, "DECREE_") {
			t.Setenv(k, "")
			os.Unsetenv(k)
		}
	}
	t.Setenv("TRACEPARENT", "")
	os.Unsetenv("TRACEPARENT")
	secret := strings.Repeat("e", 64)
	approveSecret := strings.Repeat("f", 64)
	t.Setenv(config.DefaultSecretEnv, secret)
	t.Setenv("DECREE_GO_APPROVE_SECRET", approveSecret)
	t.Setenv(config.OpenAPIEnv, "")

	proj := t.TempDir()
	initCmd := exec.Command(decree, "init")
	initCmd.Dir = proj
	if out, err := initCmd.CombinedOutput(); err != nil {
		t.Fatalf("decree init: %v\n%s", err, out)
	}
	machine := func(name, file string, scripts map[string]string) {
		write(t, config.MachineFile(proj, name), file)
		for script, body := range scripts {
			p := filepath.Join(proj, ".decree", "machines", name, "scripts", script)
			write(t, p, body)
			if err := os.Chmod(p, 0o755); err != nil {
				t.Fatal(err)
			}
		}
	}
	machine("echo_params", echoParamsMachine, map[string]string{"record": recordScript})
	machine("approval", approvalMachine, map[string]string{"notify": notifyScript, "record": recordReplyScript})
	machine("limited", limitedMachine, map[string]string{"hold": holdScript})
	machine("keyed", keyedMachine, map[string]string{"count": countScript})

	bin := t.TempDir()
	wrapper := filepath.Join(bin, "decree")
	write(t, wrapper, strings.Replace(wrapperScript, "REAL_DECREE", decree, 1))
	if err := os.Chmod(wrapper, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(proj, "decree-go.yml")
	write(t, path, strings.Replace(e2eConfig, "WRAPPER", wrapper, 1))

	in := serve(t, path)
	stopped := false
	defer func() {
		if !stopped {
			in.terminate(t, 30*time.Second)
		}
	}()
	var pid int
	waitFor(t, "the daemon's socket", func() bool {
		code, health := in.health(t)
		d, _ := health["daemon"].(map[string]any)
		pidf, _ := d["pid"].(float64)
		pid = int(pidf)
		sock, _ := health["socket"].(map[string]any)
		return code == http.StatusOK && sock["connected"] == true && pid > 0
	})
	// decree runs only for validation and as the daemon from here on.
	callsBefore := wrapperCalls(t, bin)

	// One POST, whose body opens with frontmatter: it stays body, and sets no
	// params (colour keeps its default).
	base := "http://" + in.addr
	const sent = "---\nparams: { colour: red }\n---\nSay hello.\n"
	resp := do(t, "POST", base+"/echo/hello-world", secret, sent)
	var queued struct{ ID, Machine string }
	decodeJSON(t, resp, http.StatusAccepted, &queued)
	if queued.ID == "" || queued.Machine != "echo_params" {
		t.Fatalf("POST answered %+v", queued)
	}

	// Wait until decree reports the run finished in `done`.
	run := waitFinished(t, decree, proj, queued.ID, in)
	if run.State != "done" || run.Machine != "echo_params" {
		t.Fatalf("run %s finished as %+v, want state done of echo_params", queued.ID, run)
	}

	// The script saw the configured params, typed by decree, and the body.
	got, err := os.ReadFile(filepath.Join(proj, "params.env"))
	if err != nil {
		t.Fatal(err)
	}
	want := "DECREE_DATA_COLOUR=blue\nDECREE_DATA_COUNT=3\nDECREE_DATA_PRIORITY=high\nDECREE_DATA_ROUNDS=1\nDECREE_DATA_TITLE=hello-world\n"
	if string(got) != want {
		t.Errorf("recorded params:\n%s\nwant:\n%s", got, want)
	}
	msg, err := os.ReadFile(filepath.Join(proj, "message.md"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(string(msg), "\n---\n"+sent) {
		t.Errorf("the run's message lacks the body:\n%s", msg)
	}

	// rounds=2 reaches decree as the integer 2, for echo_params, with a
	// body that names another machine unchanged.
	const other = "---\nmachine: other\n---\nTwo rounds.\n"
	resp = do(t, "POST", base+"/rounds/2", secret, other)
	var rounds struct{ ID, Machine string }
	decodeJSON(t, resp, http.StatusAccepted, &rounds)
	run = waitFinished(t, decree, proj, rounds.ID, in)
	if run.State != "done" || run.Machine != "echo_params" {
		t.Fatalf("rounds run finished as %+v, want done of echo_params", run)
	}
	got, _ = os.ReadFile(filepath.Join(proj, "params.env"))
	if !strings.Contains(string(got), "DECREE_DATA_ROUNDS=2\n") {
		t.Errorf("recorded params:\n%s\nwant DECREE_DATA_ROUNDS=2", got)
	}
	msg, _ = os.ReadFile(filepath.Join(proj, "message.md"))
	if !strings.HasSuffix(string(msg), "\n---\n"+other) || !strings.Contains(string(msg), "rounds: 2\n") {
		t.Errorf("the rounds run's message:\n%s\nwant rounds: 2 and the body unchanged", msg)
	}
	// rounds=two is a 400 naming rounds, and nothing reaches decree.
	resp = do(t, "POST", base+"/rounds/two", secret, other)
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(body), "rounds") {
		t.Errorf("rounds=two: %d %s, want 400 naming rounds", resp.StatusCode, body)
	}

	// The same request twice with Idempotency-Key: k1: one id, one run.
	var ids [2]string
	for i := range ids {
		req, _ := http.NewRequest("POST", base+"/keyed", strings.NewReader("once\n"))
		req.Header.Set("Authorization", "Bearer "+secret)
		req.Header.Set("Idempotency-Key", "k1")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if got := resp.Header.Get("Idempotency-Key"); got != "k1" {
			t.Errorf("request %d: Idempotency-Key %q, want k1 echoed", i, got)
		}
		var res struct{ ID string }
		decodeJSON(t, resp, http.StatusAccepted, &res)
		ids[i] = res.ID
	}
	if ids[0] == "" || ids[0] != ids[1] {
		t.Errorf("ids %q, want one", ids)
	}
	waitFinished(t, decree, proj, ids[0], in)

	// queue: 1, with one run holding the slot and one message waiting: a
	// third is a 503 with Retry-After: 1, and nothing is queued.
	var first, second struct{ ID string }
	decodeJSON(t, do(t, "POST", base+"/limited", secret, ""), http.StatusAccepted, &first)
	waitFor(t, "the first limited run to start", func() bool {
		b, _ := os.ReadFile(filepath.Join(proj, "limited.log"))
		return len(b) > 0
	})
	decodeJSON(t, do(t, "POST", base+"/limited", secret, ""), http.StatusAccepted, &second)
	waitFor(t, "the queue to be full", func() bool {
		resp := do(t, "POST", base+"/limited", secret, "")
		resp.Body.Close()
		if resp.StatusCode == http.StatusAccepted {
			t.Fatalf("a third message was queued for a full queue")
		}
		return resp.StatusCode == http.StatusServiceUnavailable && resp.Header.Get("Retry-After") == "1"
	})
	inbox, _ := filepath.Glob(filepath.Join(proj, ".decree", "inbox", "*.md"))
	if len(inbox) != 1 || filepath.Base(inbox[0]) != second.ID+".md" {
		t.Errorf("inbox %v, want only %s", inbox, second.ID)
	}
	write(t, filepath.Join(proj, "release"), "")
	waitFinished(t, decree, proj, first.ID, in)
	waitFinished(t, decree, proj, second.ID, in)

	// A run waits in a reply state; its notify script records the wait id.
	resp = do(t, "POST", base+"/start/approval", secret, "")
	var started struct{ ID string }
	decodeJSON(t, resp, http.StatusAccepted, &started)
	waitIDFile := filepath.Join(proj, "wait_id")
	var waitID string
	deadline := time.Now().Add(E2ETimeout)
	for {
		if b, err := os.ReadFile(waitIDFile); err == nil && len(b) > 0 {
			waitID = string(b)
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("run %s did not ask within %v; decree-go stderr:\n%s", started.ID, E2ETimeout, in.stderr)
		}
		time.Sleep(200 * time.Millisecond)
	}
	if !strings.HasPrefix(waitID, started.ID+".") {
		t.Fatalf("wait id %q is not of run %s", waitID, started.ID)
	}
	// The notify script writes the wait id before it exits; decree records the
	// wait once it has.
	for {
		st := runStatus(t, decree, proj, started.ID)
		if st != nil && st.Status == "waiting" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("run %s: %+v, want waiting", started.ID, st)
		}
		time.Sleep(200 * time.Millisecond)
	}

	// The top-level secret cannot approve it; the reply endpoint's own can,
	// with a note that starts with -.
	resp = do(t, "POST", base+"/approve/"+waitID, secret, "Looks good.")
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("approve with the top-level secret: %d, want 401", resp.StatusCode)
	}
	const note = "-m looks good."
	resp = do(t, "POST", base+"/approve/"+waitID, approveSecret, note)
	var replied struct{ ID, To, Event string }
	decodeJSON(t, resp, http.StatusAccepted, &replied)
	if replied.ID == "" || replied.To != waitID || replied.Event != "approve" {
		t.Fatalf("approve answered %+v", replied)
	}
	// A second reply to the wait is a 409 with decree's message.
	resp = do(t, "POST", base+"/approve/"+waitID, approveSecret, "again")
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	var refused struct{ Error string }
	if resp.StatusCode != http.StatusConflict || json.Unmarshal(body, &refused) != nil || refused.Error == "" {
		t.Errorf("a second reply: %d %s, want 409 with decree's message", resp.StatusCode, body)
	}
	t.Logf("a second reply: 409 %s", body)

	run = waitFinished(t, decree, proj, started.ID, in)
	if run.State != "done" || run.Machine != "approval" {
		t.Fatalf("run %s finished as %+v, want state done of approval", started.ID, run)
	}
	received, err := os.ReadFile(filepath.Join(proj, "received.md"))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"to: " + waitID, "event: approve", note} {
		if !strings.Contains(string(received), want) {
			t.Errorf("the reply the run received lacks %q:\n%s", want, received)
		}
	}

	// The run no longer waits: decree's refusal is a 409 with its message.
	resp = do(t, "POST", base+"/approve/"+waitID, approveSecret, "")
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict || json.Unmarshal(body, &refused) != nil || refused.Error == "" {
		t.Errorf("approve a finished run: %d %s, want 409 with decree's message", resp.StatusCode, body)
	}

	// The runs of keyed: one for the two keyed requests.
	if b, _ := os.ReadFile(filepath.Join(proj, "keyed.log")); string(b) != "run\n" {
		t.Errorf("keyed ran %q, want once", b)
	}
	// No decree process ran for any request.
	if calls := wrapperCalls(t, bin); len(calls) != len(callsBefore) {
		t.Errorf("decree ran for requests: %q", calls[len(callsBefore):])
	}
	for _, c := range callsBefore {
		if strings.HasPrefix(c, "emit") || strings.HasPrefix(c, "reply") {
			t.Errorf("decree ran %q", c)
		}
	}

	// Shut down: decree-go exits 0, and so has the daemon.
	stopped = true
	if code := in.terminate(t, 30*time.Second); code != 0 {
		t.Fatalf("decree-go exited %d; stderr:\n%s", code, in.stderr)
	}
	if alive(pid) {
		t.Errorf("daemon %d still running after decree-go exited", pid)
	}
	if _, err := os.Stat(filepath.Join(proj, ".decree", "inbox", queued.ID+".md")); !os.IsNotExist(err) {
		t.Errorf("message %s still in the inbox: %v", queued.ID, err)
	}
}

// wrapperCalls are the decree command lines the wrapper in bin logged.
func wrapperCalls(t *testing.T, bin string) []string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(bin, "calls.log"))
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
}

// runState is the part of `decree status <id> --format json` the test
// reads.
type runState struct{ Status, State, Machine string }

// runStatus runs `decree status <id> --format json` in the project. It
// returns nil while decree knows no such run (exit 1), as before the
// daemon claims its message.
func runStatus(t *testing.T, decree, proj, id string) *runState {
	t.Helper()
	cmd := exec.Command(decree, "status", id, "--format", "json")
	cmd.Dir = proj
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
			return nil
		}
		t.Fatalf("decree status %s: %v\n%s", id, err, stderr.String())
	}
	var st runState
	if err := json.Unmarshal(stdout.Bytes(), &st); err != nil {
		t.Fatalf("decree status %s: %v\n%s", id, err, stdout.String())
	}
	return &st
}

// waitFinished waits until run id is finished, at most E2ETimeout.
func waitFinished(t *testing.T, decree, proj, id string, in *instance) runState {
	t.Helper()
	deadline := time.Now().Add(E2ETimeout)
	var last *runState
	for {
		if last = runStatus(t, decree, proj, id); last != nil && last.Status == "finished" {
			return *last
		}
		if time.Now().After(deadline) {
			t.Fatalf("run %s not finished within %v (last: %+v); decree-go stderr:\n%s", id, E2ETimeout, last, in.stderr)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// do sends one request with the bearer secret.
func do(t *testing.T, method, url, secret, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+secret)
	resp, err := (&http.Client{Timeout: 15 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

// decodeJSON checks resp's status and decodes its body into v.
func decodeJSON(t *testing.T, resp *http.Response, status int, v any) {
	t.Helper()
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != status {
		t.Fatalf("%s %s: %d %s, want %d", resp.Request.Method, resp.Request.URL.Path, resp.StatusCode, body, status)
	}
	if err := json.NewDecoder(bytes.NewReader(body)).Decode(v); err != nil {
		t.Fatalf("%s: %v", body, err)
	}
}
