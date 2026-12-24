//go:build unix

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nats.go/micro"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/natstest"
)

// relayMachine, named NAME, records each message's n, from its subject;
// one run at a time and three messages waiting, so acks come at the pace
// of the runs.
const relayMachine = `# yaml-language-server: $schema=../../schema/v1/machine.schema.json
name: NAME
description: Record the message's n.
concurrency: 1
queue: 3
initial: record
data:
  n: { type: int, default: 0 }
states:
  record: { invoke: record, transitions: { done: done } }
  done:   { final: true }
  failed: { final: true }
`

// relayScript appends n to <machine>.log, in the project root.
const relayScript = `#!/bin/sh
set -e
echo "$DECREE_DATA_N" >> "$DECREE_PROJECT_ROOT/$DECREE_MACHINE.log"
sleep 0.1
`

// e2eNATSConfig is decree-go with HTTP, NATS emit, reply and status
// endpoints, egress and MCP. NATSONLY marks the lines a NATS-only config
// leaves out.
const e2eNATSConfig = `project: .
decree: DECREE_BIN
daemon: { enabled: false }
nats:
  url: NATS_URL
  egress: { project: e2e, machines: [relay, burst, limited, approval, keyed] }
mcp: {} # NATSONLY
endpoints:
  - path: /keyed # NATSONLY
    mcp: true # NATSONLY
    body: optional # NATSONLY
    message: { machine: keyed } # NATSONLY
  - nats: { stream: DECREE, consumer: e2e-relay, subject: e2e.relay.* }
    message:
      machine: relay
      params:
        n: { from: subject_token, index: 2, pattern: '[0-9]{1,3}' }
  - nats: { stream: DECREE, consumer: e2e-burst, subject: e2e.burst.* }
    message:
      machine: burst
      params:
        n: { from: subject_token, index: 2, pattern: '[0-9]{1,3}' }
  - nats: { stream: DECREE, consumer: e2e-limited, subject: e2e.limited }
    message: { machine: limited }
  - nats: { stream: DECREE, consumer: e2e-approval, subject: e2e.approval }
    message: { machine: approval }
  - nats: { stream: DECREE, consumer: e2e-reply, subject: e2e.reply.approval }
    action: reply
  - nats: { subject: decree.status }
    action: status
`

// e2eLongTimeout bounds the waits of the NATS end-to-end test, whose
// cases hold runs back on purpose.
const e2eLongTimeout = 60 * time.Second

// TestEndToEndNATS is SPEC.md §12's end-to-end test of HTTP, NATS and MCP
// together, with the real decree 0.6.3 and its daemon, run as compose
// runs it (in a process of its own), an in-process NATS server with one
// stream for the ingress and egress subjects, and decree-go as a process
// the test can kill:
//
//   - a message published to the ingress subject runs, and that run's
//     events arrive on the egress subject in seq order, each once after
//     dedupe by Nats-Msg-Id;
//   - 20 messages, decree-go killed (SIGKILL) after the 10th ack and
//     started again: exactly 20 runs, one per message;
//   - with the machine's queue full, ingress fetches nothing more, and it
//     resumes when the queue drains;
//   - an HTTP emit, and an MCP tool call, each start a run;
//   - NATS only, with no HTTP endpoint: a run waits in a reply state, its
//     waiting event (wait_id, options) arrives on the egress subject, a
//     reply published with that wait_id resumes it, its run_finished
//     arrives, and the NATS status subject answers it finished.
func TestEndToEndNATS(t *testing.T) {
	decree, err := exec.LookPath("decree")
	if err != nil {
		fmt.Println("TestEndToEndNATS: skipped: decree is not on PATH; install decree 0.6.3 to run the end-to-end test")
		t.Skip("decree is not on PATH")
	}
	// The test may itself run inside a decree run (the gate): its
	// DECREE_* variables must reach neither `decree init`, the daemon,
	// nor decree-go.
	for _, kv := range os.Environ() {
		if k, _, _ := strings.Cut(kv, "="); strings.HasPrefix(k, "DECREE_") {
			t.Setenv(k, "")
			os.Unsetenv(k)
		}
	}
	t.Setenv("TRACEPARENT", "")
	os.Unsetenv("TRACEPARENT")
	secret := strings.Repeat("e", 64)
	mcpSecret := strings.Repeat("m", 64)
	t.Setenv(config.DefaultSecretEnv, secret)
	t.Setenv(config.DefaultMCPSecretEnv, mcpSecret)

	// The project, in decree 0.6's layout.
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
	machine("relay", strings.Replace(relayMachine, "NAME", "relay", 1), map[string]string{"record": relayScript})
	machine("burst", strings.Replace(relayMachine, "NAME", "burst", 1), map[string]string{"record": relayScript})
	machine("limited", limitedMachine, map[string]string{"hold": holdScript})
	machine("approval", approvalMachine, map[string]string{"notify": notifyScript, "record": recordReplyScript})
	machine("keyed", keyedMachine, map[string]string{"count": countScript})

	// NATS, with one stream for the ingress and egress subjects. The
	// status subject stays outside it: a stream would answer a request to
	// it with its own ack.
	ns := natstest.Run(t)
	nc, js := ns.Connect(t)
	natstest.Stream(t, js, "DECREE", "e2e.>", "decree.runs.>")
	// The burst consumer is the operator's, with a short AckWait, so a
	// message the killed decree-go fetched and never acked comes back soon.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	_, err = js.CreateConsumer(ctx, "DECREE", jetstream.ConsumerConfig{
		Durable:       "e2e-burst",
		FilterSubject: "e2e.burst.*",
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       2 * time.Second,
	})
	cancel()
	if err != nil {
		t.Fatalf("create consumer e2e-burst: %v", err)
	}
	egress := followEgress(t, nc)

	// decree daemon, in a process of its own, as in compose.
	startDaemon(t, decree, proj)

	full := strings.NewReplacer("DECREE_BIN", decree, "NATS_URL", ns.URL, " # NATSONLY", "").Replace(e2eNATSConfig)
	fullPath := filepath.Join(proj, "decree-go.yml")
	write(t, fullPath, full)
	var natsOnly []string
	for _, line := range strings.Split(e2eNATSConfig, "\n") {
		if !strings.HasSuffix(line, "# NATSONLY") {
			natsOnly = append(natsOnly, line)
		}
	}
	natsOnlyPath := filepath.Join(proj, "decree-go-nats-only.yml")
	write(t, natsOnlyPath, strings.NewReplacer("DECREE_BIN", decree, "NATS_URL", ns.URL).Replace(strings.Join(natsOnly, "\n")))
	if code, out, errOut := runCLI("-check", "-config", fullPath); code != 0 {
		t.Fatalf("-check: exit %d\n%s%s", code, out, errOut)
	}

	gw := startChild(t, fullPath)
	t.Logf("e2e: decree-go up, with HTTP, NATS emit, reply and status endpoints, egress and MCP")

	// Case 1: a message on the ingress subject runs, and its events arrive
	// on the egress subject in seq order, each once after dedupe.
	natstest.Publish(t, js, "e2e.relay.0", "first", nats.Header{"Nats-Msg-Id": {"relay-0"}})
	var firstRun string
	waitUntil(t, "the relay run's run_finished on the egress subject", e2eLongTimeout, gw, func() bool {
		for _, e := range egress.events() {
			if e.machine == "relay" && e.typ == "run_finished" {
				firstRun = e.run
				return true
			}
		}
		return false
	})
	seqs := egress.checkRun(t, proj, firstRun)
	t.Logf("e2e: case 1: ingress message ran as %s; its %d events arrived on decree.runs.relay.%s.* in seq order %v, each once after dedupe by Nats-Msg-Id",
		firstRun, len(seqs), strings.ReplaceAll(firstRun, ".", "_"), seqs)

	// Case 2: 20 messages; decree-go killed after the 10th ack, and started
	// again: 20 runs, one per message.
	for n := 1; n <= 20; n++ {
		natstest.Publish(t, js, "e2e.burst."+strconv.Itoa(n), "message "+strconv.Itoa(n), nats.Header{"Nats-Msg-Id": {"burst-" + strconv.Itoa(n)}})
	}
	waitUntil(t, "the 10th ack", e2eLongTimeout, gw, func() bool { return gw.queued("e2e-burst") >= 10 })
	gw.kill(t)
	atKill := natstest.ConsumerInfo(t, js, "DECREE", "e2e-burst")
	t.Logf("e2e: case 2: decree-go killed (SIGKILL) after it acked %d of the 20 messages; the consumer had %d delivered and not acked, %d not yet delivered",
		gw.queued("e2e-burst"), atKill.NumAckPending, atKill.NumPending)
	gw = startChild(t, fullPath)
	t.Logf("e2e: case 2: decree-go started again")
	waitUntil(t, "the burst queue to drain", e2eLongTimeout, gw, func() bool {
		info := natstest.ConsumerInfo(t, js, "DECREE", "e2e-burst")
		if info.NumPending != 0 || info.NumAckPending != 0 {
			return false
		}
		runs := runsOf(t, decree, proj, "burst")
		return len(runs) >= 20 && allFinished(runs)
	})
	runs := runsOf(t, decree, proj, "burst")
	if len(runs) != 20 {
		t.Errorf("burst has %d runs, want 20, one per message", len(runs))
	}
	logged := relayLog(t, proj, "burst")
	want := make([]int, 20)
	for i := range want {
		want[i] = i + 1
	}
	if !slices.Equal(logged, want) {
		t.Errorf("burst ran for n = %v, want each of 1..20 once", logged)
	}
	t.Logf("e2e: case 2: the queue drained: exactly %d burst runs, one per message: n = %v", len(runs), logged)

	// Case 3: with limited's queue full (one run, one message waiting),
	// ingress fetches nothing more; it resumes when the queue drains.
	limited := func(i int) {
		natstest.Publish(t, js, "e2e.limited", "hold "+strconv.Itoa(i), nats.Header{"Nats-Msg-Id": {"limited-" + strconv.Itoa(i)}})
	}
	limited(1)
	limited(2)
	waitUntil(t, "one limited run and one message waiting", e2eLongTimeout, gw, func() bool {
		b, _ := os.ReadFile(filepath.Join(proj, "limited.log"))
		return len(b) > 0 && gw.queued("e2e-limited") == 2
	})
	// decree's credits notifications settle; the queue is full.
	time.Sleep(500 * time.Millisecond)
	before := natstest.ConsumerInfo(t, js, "DECREE", "e2e-limited")
	limited(3)
	limited(4)
	time.Sleep(2 * time.Second) // ample time to fetch them, were it to
	info := natstest.ConsumerInfo(t, js, "DECREE", "e2e-limited")
	if info.Delivered.Consumer != before.Delivered.Consumer || info.NumAckPending != 0 || info.NumPending != 2 || gw.queued("e2e-limited") != 2 {
		t.Fatalf("queue full: %d delivered (%d before), %d awaiting an ack, %d pending, %d queued; want nothing more fetched: 2 pending, 2 queued",
			info.Delivered.Consumer, before.Delivered.Consumer, info.NumAckPending, info.NumPending, gw.queued("e2e-limited"))
	}
	t.Logf("e2e: case 3: limited's queue full (1 running, 1 waiting): 2 more published, %d pending, none fetched or queued in 2 s", info.NumPending)
	write(t, filepath.Join(proj, "release"), "")
	waitUntil(t, "the limited queue to drain", e2eLongTimeout, gw, func() bool {
		info := natstest.ConsumerInfo(t, js, "DECREE", "e2e-limited")
		runs := runsOf(t, decree, proj, "limited")
		return info.NumPending == 0 && info.NumAckPending == 0 && len(runs) == 4 && allFinished(runs)
	})
	t.Logf("e2e: case 3: released: ingress resumed; 4 limited runs finished, the consumer has nothing pending")

	// Case 5: an HTTP emit, and an MCP tool call, each start a run.
	resp := do(t, "POST", "http://"+gw.addr+"/keyed", secret, "from HTTP")
	var httpRun struct{ ID, Machine string }
	decodeJSON(t, resp, http.StatusAccepted, &httpRun)
	cs := mcpConnect(t, "http://"+gw.addr+config.DefaultMCPPath, mcpSecret)
	ctx, cancel = context.WithTimeout(context.Background(), 15*time.Second)
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "keyed", Arguments: map[string]any{"body": "from MCP"}})
	cancel()
	if err != nil {
		t.Fatalf("MCP call keyed: %v", err)
	}
	raw, _ := json.Marshal(res.StructuredContent)
	var mcpRun struct{ ID, Machine string }
	if res.IsError || json.Unmarshal(raw, &mcpRun) != nil || mcpRun.ID == "" {
		t.Fatalf("MCP call keyed: error %v, %s", res.IsError, raw)
	}
	cs.Close()
	for _, id := range []string{httpRun.ID, mcpRun.ID} {
		if st := waitRun(t, decree, proj, id, gw); st.State != "done" || st.Machine != "keyed" {
			t.Errorf("run %s finished as %+v, want done of keyed", id, st)
		}
	}
	if b, _ := os.ReadFile(filepath.Join(proj, "keyed.log")); string(b) != "run\nrun\n" {
		t.Errorf("keyed ran %q, want twice", b)
	}
	t.Logf("e2e: case 5: HTTP POST /keyed started run %s, MCP tool keyed started run %s; both finished", httpRun.ID, mcpRun.ID)
	if code := gw.term(t); code != 0 {
		t.Fatalf("decree-go exited %d; stderr:\n%s", code, gw.stderr)
	}

	// Case 4: NATS only.
	gw = startChild(t, natsOnlyPath)
	if code, _ := gw.healthCode(t); code != http.StatusOK {
		t.Fatalf("NATS-only /healthz: %d", code)
	}
	resp, err = http.Post("http://"+gw.addr+"/keyed", "text/plain", strings.NewReader("x"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("NATS-only POST /keyed: %d, want 404: no HTTP endpoint", resp.StatusCode)
	}
	t.Logf("e2e: case 4: decree-go up with NATS only: no HTTP endpoint (POST /keyed is 404), no MCP")
	// The service knows its run by its trace: the message's traceparent
	// becomes the run's, and every event carries its trace_id.
	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	natstest.Publish(t, js, "e2e.approval", "Approve the e2e?", nats.Header{
		"Nats-Msg-Id": {"approval-1"},
		"traceparent": {"00-" + traceID + "-00f067aa0ba902b7-01"},
	})
	var waiting egressEvent
	waitUntil(t, "the approval run's waiting event on the egress subject", e2eLongTimeout, gw, func() bool {
		for _, e := range egress.events() {
			var ev struct {
				TraceID string `json:"trace_id"`
			}
			if e.typ == "waiting" && json.Unmarshal(e.data, &ev) == nil && ev.TraceID == traceID {
				waiting = e
				return true
			}
		}
		return false
	})
	var w struct {
		WaitID  string   `json:"wait_id"`
		Options []string `json:"options"`
	}
	if err := json.Unmarshal(waiting.data, &w); err != nil || !strings.HasPrefix(w.WaitID, waiting.run+".") || !slices.Equal(w.Options, []string{"approve", "reject"}) {
		t.Fatalf("waiting event %s (%v), want a wait_id of run %s and options [approve reject]", waiting.data, err, waiting.run)
	}
	if waiting.machine != "approval" {
		t.Fatalf("the run of trace %s is of %s, want approval", traceID, waiting.machine)
	}
	t.Logf("e2e: case 4: run %s, found by the trace_id of the message's traceparent, waits: its waiting event arrived on %s with wait_id %s and options %v", waiting.run, waiting.subject, w.WaitID, w.Options)
	reply, _ := json.Marshal(map[string]string{"to": w.WaitID, "event": "approve", "note": "approved over NATS"})
	natstest.Publish(t, js, "e2e.reply.approval", string(reply), nil)
	var finished egressEvent
	waitUntil(t, "the approval run's run_finished on the egress subject", e2eLongTimeout, gw, func() bool {
		for _, e := range egress.events() {
			if e.run == waiting.run && e.typ == "run_finished" {
				finished = e
				return true
			}
		}
		return false
	})
	t.Logf("e2e: case 4: reply published to e2e.reply.approval; run_finished arrived on %s: %s", finished.subject, finished.data)
	m, err := nc.Request("decree.status", []byte(`{"id": "`+waiting.run+`"}`), 15*time.Second)
	if err != nil {
		t.Fatalf("status request: %v", err)
	}
	var st runState
	if code := m.Header.Get(micro.ErrorCodeHeader); code != "" || json.Unmarshal(m.Data, &st) != nil || st.Status != "finished" || st.State != "done" {
		t.Fatalf("status request: code %q, %s; want the run finished in done", code, m.Data)
	}
	if received, err := os.ReadFile(filepath.Join(proj, "received.md")); err != nil || !strings.Contains(string(received), "approved over NATS") {
		t.Errorf("the reply the run received: %s (%v), want the note", received, err)
	}
	t.Logf("e2e: case 4: a request to decree.status answered run %s: status %s, state %s", waiting.run, st.Status, st.State)
	if code := gw.term(t); code != 0 {
		t.Fatalf("decree-go exited %d; stderr:\n%s", code, gw.stderr)
	}

	// Every run of the four machines: its events arrived on the egress
	// subject in seq order, each once after dedupe, none missing.
	total := 0
	for _, name := range []string{"relay", "burst", "limited", "approval", "keyed"} {
		for _, r := range runsOf(t, decree, proj, name) {
			total += len(egress.checkRun(t, proj, r.ID))
		}
	}
	t.Logf("e2e: egress: %d events of 28 runs arrived in seq order, each once after dedupe by Nats-Msg-Id (%d messages with duplicates)", total, egress.received())
}

// child is decree-go running as a process of its own: the test binary
// with childEnv set.
type child struct {
	cmd    *exec.Cmd
	addr   string
	stderr *syncBuffer
	exited chan struct{}
	code   int
}

// startChild starts decree-go on the config at path, and waits until it is
// healthy, its NATS endpoints have started and its egress follows decree's
// events.
func startChild(t *testing.T, path string) *child {
	t.Helper()
	c := &child{addr: freeAddr(t), stderr: &syncBuffer{}, exited: make(chan struct{})}
	c.cmd = exec.Command(os.Args[0], "-config", path)
	c.cmd.Env = append(os.Environ(), childEnv+"=1", config.ListenEnv+"="+c.addr)
	c.cmd.Stdout = io.Discard
	c.cmd.Stderr = c.stderr
	if err := c.cmd.Start(); err != nil {
		t.Fatalf("start decree-go: %v", err)
	}
	go func() {
		c.cmd.Wait()
		c.code = c.cmd.ProcessState.ExitCode()
		close(c.exited)
	}()
	t.Cleanup(func() {
		select {
		case <-c.exited:
		default:
			c.cmd.Process.Kill()
			<-c.exited
		}
	})
	waitUntil(t, "decree-go to be ready", 30*time.Second, c, func() bool {
		code, health := c.healthCode(t)
		if code != http.StatusOK {
			return false
		}
		n, _ := health["nats"].(map[string]any)
		logs := c.stderr.String()
		return n["connected"] == true &&
			strings.Contains(logs, `"msg":"following decree's events"`) &&
			strings.Count(logs, `"msg":"NATS endpoint started"`) >= 5
	})
	return c
}

// queued is how many messages decree-go's consumer acked once decree
// queued them: its "queued" records.
func (c *child) queued(consumer string) int {
	n := 0
	for _, line := range strings.Split(c.stderr.String(), "\n") {
		if strings.Contains(line, `"msg":"queued"`) && strings.Contains(line, `"consumer":"`+consumer+`"`) {
			n++
		}
	}
	return n
}

// healthCode is GET /healthz's status and body; 0 while nothing answers.
func (c *child) healthCode(t *testing.T) (int, map[string]any) {
	t.Helper()
	resp, err := http.Get("http://" + c.addr + "/healthz")
	if err != nil {
		return 0, nil
	}
	defer resp.Body.Close()
	var body map[string]any
	json.NewDecoder(resp.Body).Decode(&body)
	return resp.StatusCode, body
}

// kill ends decree-go with SIGKILL: no shutdown of any kind.
func (c *child) kill(t *testing.T) {
	t.Helper()
	if err := c.cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	<-c.exited
}

// term sends decree-go SIGTERM and returns its exit code.
func (c *child) term(t *testing.T) int {
	t.Helper()
	if err := c.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case <-c.exited:
		return c.code
	case <-time.After(30 * time.Second):
		t.Fatalf("decree-go did not exit within 30 s; stderr:\n%s", c.stderr)
		return -1
	}
}

// waitUntil polls cond every 50 ms, at most within; it fails the test,
// with decree-go's log, when cond stays false or decree-go exits.
func waitUntil(t *testing.T, what string, within time.Duration, c *child, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		select {
		case <-c.exited:
			t.Fatalf("decree-go exited %d while waiting for %s; stderr:\n%s", c.code, what, c.stderr)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s; decree-go stderr:\n%s", within, what, c.stderr)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// startDaemon runs `decree daemon` in proj until the test ends, and waits
// for its socket.
func startDaemon(t *testing.T, decree, proj string) {
	t.Helper()
	cmd := exec.Command(decree, "daemon", "--interval", "1s", "--no-color")
	cmd.Dir = proj
	out := &syncBuffer{}
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Start(); err != nil {
		t.Fatalf("decree daemon: %v", err)
	}
	done := make(chan struct{})
	go func() { cmd.Wait(); close(done) }()
	t.Cleanup(func() {
		cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			cmd.Process.Kill()
			<-done
		}
		if t.Failed() {
			t.Logf("decree daemon output:\n%s", out)
		}
	})
	sock := filepath.Join(proj, ".decree", "daemon.sock")
	deadline := time.Now().Add(30 * time.Second)
	for {
		if _, err := os.Stat(sock); err == nil {
			return
		}
		select {
		case <-done:
			t.Fatalf("decree daemon exited:\n%s", out)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("decree daemon serves no socket after 30 s:\n%s", out)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// egressEvent is one message on the egress subjects.
type egressEvent struct {
	subject, msgID, machine, run, typ string
	seq                               int
	data                              []byte
}

// egressLog collects what is published on decree.runs.>, as a plain NATS
// subscriber sees it: duplicates included.
type egressLog struct {
	mu  sync.Mutex
	all []egressEvent
}

// followEgress subscribes to decree.runs.> until the test ends.
func followEgress(t *testing.T, nc *nats.Conn) *egressLog {
	t.Helper()
	l := &egressLog{}
	sub, err := nc.Subscribe("decree.runs.>", func(m *nats.Msg) {
		var ev struct {
			Seq     int    `json:"seq"`
			Type    string `json:"type"`
			Machine string `json:"machine"`
			RunID   string `json:"run_id"`
		}
		json.Unmarshal(m.Data, &ev)
		l.mu.Lock()
		defer l.mu.Unlock()
		l.all = append(l.all, egressEvent{
			subject: m.Subject, msgID: m.Header.Get("Nats-Msg-Id"),
			machine: strings.Split(m.Subject, ".")[2], run: m.Header.Get("ce-subject"),
			typ: ev.Type, seq: ev.Seq, data: m.Data,
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sub.Unsubscribe() })
	return l
}

// events are the messages received, deduped by Nats-Msg-Id, in the order
// they arrived.
func (l *egressLog) events() []egressEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	seen := map[string]bool{}
	var out []egressEvent
	for _, e := range l.all {
		if !seen[e.msgID] {
			seen[e.msgID] = true
			out = append(out, e)
		}
	}
	return out
}

func (l *egressLog) received() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.all)
}

// checkRun checks that run's events arrived in seq order, each once
// after dedupe, and every event of its events.jsonl among them; it
// returns their seqs. It waits for the last of them, at most 10 s.
func (l *egressLog) checkRun(t *testing.T, proj, run string) []int {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(proj, ".decree", "runs", run, "events.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	var seqs []int
	deadline := time.Now().Add(10 * time.Second)
	for {
		seqs = seqs[:0]
		for _, e := range l.events() {
			if e.run != run {
				continue
			}
			if e.msgID != run+":"+strconv.Itoa(e.seq) || e.subject != "decree.runs."+e.machine+"."+strings.ReplaceAll(run, ".", "_")+"."+e.typ {
				t.Errorf("run %s: event %d on %s with Nats-Msg-Id %s", run, e.seq, e.subject, e.msgID)
			}
			seqs = append(seqs, e.seq)
		}
		if len(seqs) >= len(lines) || time.Now().After(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	for i, s := range seqs {
		if s != i+1 {
			t.Errorf("run %s: events arrived as seqs %v, want 1..%d in order, each once", run, seqs, len(lines))
			break
		}
	}
	if len(seqs) != len(lines) {
		t.Errorf("run %s: %d events on the egress subject, %d in events.jsonl", run, len(seqs), len(lines))
	}
	return slices.Clone(seqs)
}

// listedRun is a run as `decree status --all --format json` lists it.
type listedRun struct {
	ID, Machine, State string
	finished           bool
}

// runsOf are the runs of machine, from `decree status --all --format json`.
func runsOf(t *testing.T, decree, proj, machine string) []listedRun {
	t.Helper()
	cmd := exec.Command(decree, "status", "--all", "--format", "json")
	cmd.Dir = proj
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("decree status --all: %v\n%s", err, stderr.String())
	}
	var st struct {
		Runs struct {
			Active, Interrupted, Pending, Waiting []listedRun
			Finished                              map[string][]listedRun
		}
	}
	if err := json.Unmarshal(stdout.Bytes(), &st); err != nil {
		t.Fatalf("decree status --all: %v\n%s", err, stdout.String())
	}
	var out []listedRun
	for _, group := range [][]listedRun{st.Runs.Active, st.Runs.Interrupted, st.Runs.Pending, st.Runs.Waiting} {
		for _, r := range group {
			if r.Machine == machine {
				out = append(out, r)
			}
		}
	}
	for _, group := range st.Runs.Finished {
		for _, r := range group {
			if r.Machine == machine {
				r.finished = true
				out = append(out, r)
			}
		}
	}
	return out
}

func allFinished(runs []listedRun) bool {
	for _, r := range runs {
		if !r.finished {
			return false
		}
	}
	return true
}

// relayLog is <machine>.log's numbers, sorted.
func relayLog(t *testing.T, proj, machine string) []int {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(proj, machine+".log"))
	if err != nil {
		t.Fatal(err)
	}
	var ns []int
	for _, f := range strings.Fields(string(raw)) {
		n, err := strconv.Atoi(f)
		if err != nil {
			t.Fatalf("%s.log: %v", machine, err)
		}
		ns = append(ns, n)
	}
	slices.Sort(ns)
	return ns
}

// waitRun waits until run id is finished.
func waitRun(t *testing.T, decree, proj, id string, c *child) runState {
	t.Helper()
	var last *runState
	waitUntil(t, "run "+id+" to finish", e2eLongTimeout, c, func() bool {
		last = runStatus(t, decree, proj, id)
		return last != nil && last.Status == "finished"
	})
	return *last
}

// bearer adds the MCP secret to each request.
type bearer struct {
	secret string
	next   http.RoundTripper
}

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+b.secret)
	return b.next.RoundTrip(r)
}

// mcpConnect opens an MCP session to endpoint with secret.
func mcpConnect(t *testing.T, endpoint, secret string) *mcp.ClientSession {
	t.Helper()
	c := mcp.NewClient(&mcp.Implementation{Name: "e2e", Version: "1"}, nil)
	tr := &mcp.StreamableClientTransport{
		Endpoint:   endpoint,
		HTTPClient: &http.Client{Transport: bearer{secret, http.DefaultTransport}},
		MaxRetries: -1,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cs, err := c.Connect(ctx, tr, nil)
	if err != nil {
		t.Fatalf("MCP connect: %v", err)
	}
	return cs
}
