package natsingress

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/decreesock"
	"github.com/jtmckay/decree-go/internal/decreetest"
	"github.com/jtmckay/decree-go/internal/natstest"
)

const fulfilMachine = `name: fulfil
description: test machine
initial: run
data:
  region: { type: string }
  count:  { type: int, default: 0 }
states:
  run: { invoke: run, transitions: { done: done } }
  done: { final: true }
`

// syncBuffer is a log sink the test reads while decree-go writes.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

// env is one test's world: a project with the fulfil machine, the stub
// of decree's socket, a client of it, an in-process NATS server with
// JetStream, and the ingress under test.
type env struct {
	proj string
	sock *decreetest.Socket
	cl   *decreesock.Client
	ns   *natstest.Server
	nc   *nats.Conn
	js   jetstream.JetStream
	in   *Ingress
	logs *syncBuffer
	cfg  *config.Config
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// newEnv makes the world; prepare runs before the ingress starts (to set
// queue bounds or create streams), and body is the config's endpoints
// and limits, after a nats: block naming the server.
func newEnv(t *testing.T, body string, prepare func(e *env)) *env {
	t.Helper()
	e := &env{proj: t.TempDir(), logs: &syncBuffer{}}
	path := config.MachineFile(e.proj, "fulfil")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(fulfilMachine), 0o644); err != nil {
		t.Fatal(err)
	}
	e.sock = decreetest.ServeSocket(t, e.proj, "fulfil")
	e.ns = natstest.Run(t)
	e.nc, e.js = e.ns.Connect(t)
	if prepare != nil {
		prepare(e)
	}
	e.cfg = e.load(t, body)

	logger := slog.New(slog.NewJSONHandler(e.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	e.cl = decreesock.New(e.sock.Path)
	e.cl.Logger = logger
	e.cl.SetMaxInFlight(e.cfg.Limits.MaxInFlight)
	e.cl.Watch(e.cfg.EmitMachines())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); e.cl.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	waitFor(t, "the socket client", e.cl.Ready)

	in, err := New(e.cfg, e.cl, logger)
	if err != nil {
		t.Fatal(err)
	}
	e.in = in
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		in.Stop(ctx)
	})
	return e
}

// load parses and validates a config in the project.
func (e *env) load(t *testing.T, body string) *config.Config {
	t.Helper()
	path := filepath.Join(e.proj, ".decree", "decree-go.yml")
	if err := os.WriteFile(path, []byte("nats:\n  url: "+e.ns.URL+"\n"+body), 0o644); err != nil {
		t.Fatal(err)
	}
	c, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if errs := config.Validate(c, config.Options{SkipDecree: true}); errs != nil {
		t.Fatalf("config invalid:\n%v", errs)
	}
	return c
}

func (e *env) apply(t *testing.T) {
	t.Helper()
	if err := e.in.Apply(e.cfg); err != nil {
		t.Fatal(err)
	}
}

// settled is how many of a consumer's messages are acked or termed: those
// neither pending nor awaiting an ack.
// It is -1 before the consumer exists.
func settled(t *testing.T, js jetstream.JetStream, stream, consumer string, total int) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := js.Consumer(ctx, stream, consumer)
	if err != nil {
		return -1
	}
	info, err := c.Info(ctx)
	if err != nil {
		return -1
	}
	return total - int(info.NumPending) - info.NumAckPending
}

// terminations subscribes to JetStream's advisories of termed messages.
func terminations(t *testing.T, nc *nats.Conn, stream, consumer string) *nats.Subscription {
	t.Helper()
	sub, err := nc.SubscribeSync("$JS.EVENT.ADVISORY.CONSUMER.MSG_TERMINATED." + stream + "." + consumer)
	if err != nil {
		t.Fatal(err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}
	return sub
}

type emitSent struct {
	Machine        string         `json:"machine"`
	Params         map[string]any `json:"params"`
	Body           string         `json:"body"`
	IdempotencyKey string         `json:"idempotency_key"`
	Traceparent    string         `json:"traceparent"`
}

const ordersEndpoint = `endpoints:
  - nats: { stream: ORDERS, consumer: decree-orders, subject: orders.*.created%s }
    action: emit
    message:
      machine: fulfil
      params:
        region: { from: subject_token, index: 1, pattern: '^[a-z]{2}-[a-z]+$' }
        count: 3
`

func orders(deadLetter string) string {
	if deadLetter != "" {
		return fmt.Sprintf(ordersEndpoint, ", dead_letter: "+deadLetter)
	}
	return fmt.Sprintf(ordersEndpoint, "")
}

// TestAcceptanceFiveEmitsAcked: 5 messages on an emit endpoint's subject
// reach the stub as 5 emits, each with its idempotency_key, and all 5
// are acked.
func TestAcceptanceFiveEmitsAcked(t *testing.T) {
	e := newEnv(t, orders(""), func(e *env) { natstest.Stream(t, e.js, "ORDERS", "orders.>") })
	e.apply(t)
	tp := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	for i := 1; i <= 5; i++ {
		h := nats.Header{}
		if i == 5 {
			h.Set(MsgIDHeader, "order-5")
			h.Set("traceparent", tp)
		}
		natstest.Publish(t, e.js, "orders.eu-west.created", fmt.Sprintf("order %d\n", i), h)
	}
	waitFor(t, "5 acks", func() bool { return settled(t, e.js, "ORDERS", "decree-orders", 5) == 5 })

	reqs := e.sock.Requests("emit")
	if len(reqs) != 5 {
		t.Fatalf("decree got %d emits, want 5", len(reqs))
	}
	keys := map[string]bool{}
	for _, r := range reqs {
		var p emitSent
		r.Decode(t, &p)
		keys[p.IdempotencyKey] = true
		if p.Machine != "fulfil" || p.Params["region"] != "eu-west" || p.Params["count"] != float64(3) || !strings.HasPrefix(p.Body, "order ") {
			t.Errorf("emit %+v", p)
		}
		if p.IdempotencyKey == "nats:ORDERS:order-5" && p.Traceparent != tp {
			t.Errorf("traceparent %q, want %q", p.Traceparent, tp)
		}
	}
	for _, k := range []string{"nats:ORDERS:1", "nats:ORDERS:2", "nats:ORDERS:3", "nats:ORDERS:4", "nats:ORDERS:order-5"} {
		if !keys[k] {
			t.Errorf("no emit with idempotency_key %s; got %v", k, keys)
		}
	}
	if info := natstest.ConsumerInfo(t, e.js, "ORDERS", "decree-orders"); info.NumRedelivered != 0 || info.NumAckPending != 0 || info.NumPending != 0 {
		t.Errorf("consumer: %d redelivered, %d awaiting an ack, %d pending", info.NumRedelivered, info.NumAckPending, info.NumPending)
	}
	if logs := e.logs.String(); strings.Contains(logs, "eu-west") || strings.Contains(logs, "order 1") || strings.Contains(logs, "order-5") {
		t.Errorf("logs hold a subject token, header value or body:\n%s", logs)
	}
	if logs := e.logs.String(); !strings.Contains(logs, `"stream":"ORDERS"`) || !strings.Contains(logs, `"consumer":"decree-orders"`) {
		t.Errorf("logs do not name the stream and consumer:\n%s", logs)
	}
}

// TestAcceptanceCreditsBoundTheFetch: with 2 credits and two endpoints
// feeding the machine, at most 2 emits are in flight at any time, and the
// rest stay unacked until a credits notification raises the count.
func TestAcceptanceCreditsBoundTheFetch(t *testing.T) {
	two := `endpoints:
  - nats: { stream: A, consumer: ca, subject: a.* }
    message: { machine: fulfil, params: { region: { from: subject_token, index: 1, pattern: '[a-z]+' } } }
  - nats: { stream: B, consumer: cb, subject: b.* }
    message: { machine: fulfil, params: { region: { from: subject_token, index: 1, pattern: '[a-z]+' } } }
`
	e := newEnv(t, two, func(e *env) {
		natstest.Stream(t, e.js, "A", "a.*")
		natstest.Stream(t, e.js, "B", "b.*")
		e.sock.SetQueue("fulfil", 2)
	})
	waitFor(t, "2 credits", func() bool { n, _, _ := e.cl.Available("fulfil"); return n == 2 })
	e.sock.SetDelay("emit", 100*time.Millisecond)
	for i := 0; i < 5; i++ {
		natstest.Publish(t, e.js, "a.x", "m", nil)
		natstest.Publish(t, e.js, "b.y", "m", nil)
	}
	e.apply(t)

	acked := func() int {
		return settled(t, e.js, "A", "ca", 5) + settled(t, e.js, "B", "cb", 5)
	}
	waitFor(t, "2 queued", func() bool { return e.sock.Queued("fulfil") == 2 && acked() == 2 })
	time.Sleep(500 * time.Millisecond)
	if got := e.sock.Queued("fulfil"); got != 2 {
		t.Fatalf("%d queued with 2 credits", got)
	}
	if got := acked(); got != 2 {
		t.Fatalf("%d messages acked with 2 credits, want 2", got)
	}
	// The rest wait: in the stream, or held unacked by decree-go after a
	// -32001 for the moment between an answer and its notification.
	pending := 0
	for _, c := range [][2]string{{"A", "ca"}, {"B", "cb"}} {
		info := natstest.ConsumerInfo(t, e.js, c[0], c[1])
		pending += int(info.NumPending) + info.NumAckPending
	}
	if pending != 8 {
		t.Errorf("%d messages unacked, want 8", pending)
	}

	// The daemon claims both: the notification raises the credits, and
	// the next two are queued.
	e.sock.Claim("fulfil")
	e.sock.Claim("fulfil")
	waitFor(t, "4 acked", func() bool { return acked() == 4 })
	time.Sleep(300 * time.Millisecond)
	if got := acked(); got != 4 {
		t.Errorf("%d acked after 2 claims, want 4", got)
	}
	if n := maxInFlight(e.sock.Requests("emit")); n > 2 {
		t.Errorf("%d emits in flight at once, want at most 2", n)
	}
}

// maxInFlight is the most requests that were in flight at once.
func maxInFlight(reqs []decreetest.Request) int {
	best := 0
	for _, r := range reqs {
		n := 0
		for _, o := range reqs {
			if !o.Received.After(r.Received) && (o.Answered.IsZero() || o.Answered.After(r.Received)) {
				n++
			}
		}
		best = max(best, n)
	}
	return best
}

// TestAcceptanceQueueFullHeldThenAcked: a -32001 neither acks nor terms
// the message; decree-go sends InProgress while it waits, and once a
// notification raises the credits the emit is sent again and acked.
func TestAcceptanceQueueFullHeldThenAcked(t *testing.T) {
	e := newEnv(t, orders(""), func(e *env) {
		natstest.Stream(t, e.js, "ORDERS", "orders.>")
		e.sock.SetQueue("fulfil", 5)
	})
	terms := terminations(t, e.nc, "ORDERS", "decree-orders")
	e.sock.FailNext("emit", &decreetest.RPCError{Code: decreesock.CodeQueueFull, Message: "Queue full", Data: map[string]any{"machine": "fulfil", "queue": 5}}, 1)
	natstest.Publish(t, e.js, "orders.eu-west.created", "x", nil)
	e.apply(t)

	waitFor(t, "the first answer", func() bool {
		r := e.sock.Requests("emit")
		return len(r) == 1 && r[0].Answer != nil
	})
	time.Sleep(300 * time.Millisecond)
	info := natstest.ConsumerInfo(t, e.js, "ORDERS", "decree-orders")
	if info.NumAckPending != 1 || info.NumRedelivered != 0 {
		t.Fatalf("after -32001: %d awaiting an ack, %d redelivered; want 1, 0", info.NumAckPending, info.NumRedelivered)
	}
	if len(e.sock.Requests("emit")) != 1 {
		t.Fatal("sent again before the credits rose")
	}

	e.sock.SetQueue("fulfil", 5) // a credits notification: 5
	waitFor(t, "the ack", func() bool { return settled(t, e.js, "ORDERS", "decree-orders", 1) == 1 })
	reqs := e.sock.Requests("emit")
	if len(reqs) != 2 {
		t.Fatalf("%d emits, want 2", len(reqs))
	}
	if !strings.Contains(string(reqs[1].Answer), `"id"`) {
		t.Errorf("second answer %s", reqs[1].Answer)
	}
	if _, err := terms.NextMsg(200 * time.Millisecond); err == nil {
		t.Error("the message was termed")
	}
	if e.sock.Queued("fulfil") != 1 {
		t.Errorf("%d queued, want 1", e.sock.Queued("fulfil"))
	}
}

// TestQueueFullNakAfterAckWait: credits that do not rise within the
// consumer's AckWait leave the message nakked with a delay, and it is
// queued once they rise.
func TestQueueFullNakAfterAckWait(t *testing.T) {
	e := newEnv(t, orders(""), func(e *env) {
		st := natstest.Stream(t, e.js, "ORDERS", "orders.>")
		if _, err := st.CreateConsumer(context.Background(), jetstream.ConsumerConfig{
			Durable: "decree-orders", FilterSubject: "orders.*.created", AckPolicy: jetstream.AckExplicitPolicy, AckWait: 300 * time.Millisecond,
		}); err != nil {
			t.Fatal(err)
		}
		e.sock.SetQueue("fulfil", 5)
	})
	e.sock.FailNext("emit", &decreetest.RPCError{Code: decreesock.CodeQueueFull, Message: "Queue full"}, 1)
	natstest.Publish(t, e.js, "orders.eu-west.created", "x", nil)
	e.apply(t)
	waitFor(t, "the nak", func() bool { return strings.Contains(e.logs.String(), "nakked with a delay") })
	e.sock.SetQueue("fulfil", 5)
	waitFor(t, "the ack", func() bool { return settled(t, e.js, "ORDERS", "decree-orders", 1) == 1 })
	if e.sock.Queued("fulfil") != 1 {
		t.Errorf("%d queued, want 1", e.sock.Queued("fulfil"))
	}
}

var invalidParams = &decreetest.RPCError{Code: decreesock.CodeInvalidParams, Message: "Invalid params", Data: "param region is not allowed here"}

// TestAcceptanceInvalidToDeadLetter: a message decree answers -32602 is
// published to the dead-letter subject with its headers, then termed.
func TestAcceptanceInvalidToDeadLetter(t *testing.T) {
	e := newEnv(t, orders("orders.dead"), func(e *env) { natstest.Stream(t, e.js, "ORDERS", "orders.*.created") })
	terms := terminations(t, e.nc, "ORDERS", "decree-orders")
	dead, err := e.nc.SubscribeSync("orders.dead")
	if err != nil {
		t.Fatal(err)
	}
	e.nc.Flush()
	e.sock.Fail("emit", invalidParams)
	h := nats.Header{}
	h.Set("X-Order", "42")
	h.Set(MsgIDHeader, "o-42")
	natstest.Publish(t, e.js, "orders.eu-west.created", "the order", h)
	e.apply(t)

	m, err := dead.NextMsg(10 * time.Second)
	if err != nil {
		t.Fatalf("nothing on the dead-letter subject: %v", err)
	}
	if string(m.Data) != "the order" || m.Header.Get("X-Order") != "42" || m.Header.Get(MsgIDHeader) != "o-42" {
		t.Errorf("dead letter %q with headers %v", m.Data, m.Header)
	}
	if _, err := terms.NextMsg(10 * time.Second); err != nil {
		t.Fatalf("not termed: %v", err)
	}
	waitFor(t, "settled", func() bool { return settled(t, e.js, "ORDERS", "decree-orders", 1) == 1 })
	if !strings.Contains(e.logs.String(), "param region is not allowed here") {
		t.Errorf("the log lacks decree's message:\n%s", e.logs.String())
	}
}

// TestAcceptanceInvalidTermed: without dead_letter, a -32602 is termed,
// and the log has decree's message.
func TestAcceptanceInvalidTermed(t *testing.T) {
	e := newEnv(t, orders(""), func(e *env) { natstest.Stream(t, e.js, "ORDERS", "orders.>") })
	terms := terminations(t, e.nc, "ORDERS", "decree-orders")
	e.sock.Fail("emit", invalidParams)
	natstest.Publish(t, e.js, "orders.eu-west.created", "x", nil)
	e.apply(t)
	if _, err := terms.NextMsg(10 * time.Second); err != nil {
		t.Fatalf("not termed: %v", err)
	}
	waitFor(t, "the log", func() bool { return strings.Contains(e.logs.String(), "param region is not allowed here") })
	if !strings.Contains(e.logs.String(), `"level":"ERROR","msg":"decree refused the message"`) {
		t.Errorf("not logged as an error:\n%s", e.logs.String())
	}
}

// TestTokenOutsidePatternIsInvalid: a subject token that does not match
// its pattern is treated as -32602: nothing is sent, and it is termed.
func TestTokenOutsidePatternIsInvalid(t *testing.T) {
	e := newEnv(t, orders(""), func(e *env) { natstest.Stream(t, e.js, "ORDERS", "orders.>") })
	terms := terminations(t, e.nc, "ORDERS", "decree-orders")
	natstest.Publish(t, e.js, "orders.EU_WEST.created", "x", nil)
	e.apply(t)
	if _, err := terms.NextMsg(10 * time.Second); err != nil {
		t.Fatalf("not termed: %v", err)
	}
	if n := len(e.sock.Requests("emit")); n != 0 {
		t.Errorf("%d emits sent", n)
	}
	logs := e.logs.String()
	if !strings.Contains(logs, "subject token 1 does not match its pattern") || strings.Contains(logs, "EU_WEST") {
		t.Errorf("logs:\n%s", logs)
	}
	waitFor(t, "the credit back", func() bool { n, _, _ := e.cl.Available("fulfil"); return n == config.DefaultMaxInFlight })
}

// TestAcceptanceLostAckRedelivered: a message whose ack is lost is
// redelivered; the stub receives the same idempotency_key twice, answers
// the second as a duplicate, and the redelivery is acked.
func TestAcceptanceLostAckRedelivered(t *testing.T) {
	e := newEnv(t, orders(""), func(e *env) {
		st := natstest.Stream(t, e.js, "ORDERS", "orders.>")
		if _, err := st.CreateConsumer(context.Background(), jetstream.ConsumerConfig{
			Durable: "decree-orders", FilterSubject: "orders.*.created", AckPolicy: jetstream.AckExplicitPolicy, AckWait: 300 * time.Millisecond,
		}); err != nil {
			t.Fatal(err)
		}
	})
	var acks atomic.Int32
	e.in.dropAck = func() bool { return acks.Add(1) == 1 }
	h := nats.Header{}
	h.Set(MsgIDHeader, "order-7")
	natstest.Publish(t, e.js, "orders.eu-west.created", "x", h)
	e.apply(t)

	waitFor(t, "the redelivery's ack", func() bool { return settled(t, e.js, "ORDERS", "decree-orders", 1) == 1 })
	reqs := e.sock.Requests("emit")
	if len(reqs) != 2 {
		t.Fatalf("%d emits, want 2", len(reqs))
	}
	for _, r := range reqs {
		var p emitSent
		r.Decode(t, &p)
		if p.IdempotencyKey != "nats:ORDERS:order-7" {
			t.Errorf("idempotency_key %q", p.IdempotencyKey)
		}
	}
	if !strings.Contains(string(reqs[1].Answer), `"duplicate":true`) {
		t.Errorf("second answer %s, want a duplicate", reqs[1].Answer)
	}
	if e.sock.Queued("fulfil") != 1 {
		t.Errorf("%d queued, want 1", e.sock.Queued("fulfil"))
	}
	if info := natstest.ConsumerInfo(t, e.js, "ORDERS", "decree-orders"); info.NumRedelivered != 0 || info.NumAckPending != 0 {
		t.Errorf("consumer: %d redelivered, %d awaiting an ack", info.NumRedelivered, info.NumAckPending)
	}
}

// TestSocketDownNakkedAndNotFetched: with the socket down, nothing is
// fetched; a call that fails with -32603 is nakked with backoff and sent
// again later.
func TestSocketDownNakkedAndNotFetched(t *testing.T) {
	e := newEnv(t, orders(""), func(e *env) { natstest.Stream(t, e.js, "ORDERS", "orders.>") })
	e.sock.FailNext("emit", &decreetest.RPCError{Code: decreesock.CodeInternal, Message: "Internal error"}, 1)
	natstest.Publish(t, e.js, "orders.eu-west.created", "x", nil)
	e.apply(t)
	waitFor(t, "the ack after the retry", func() bool { return settled(t, e.js, "ORDERS", "decree-orders", 1) == 1 })
	if n := len(e.sock.Requests("emit")); n != 2 {
		t.Errorf("%d emits, want 2", n)
	}
	if !strings.Contains(e.logs.String(), "nakked with backoff") {
		t.Errorf("logs:\n%s", e.logs.String())
	}

	e.sock.Close()
	waitFor(t, "the socket down", func() bool { return !e.cl.Ready() })
	natstest.Publish(t, e.js, "orders.eu-west.created", "y", nil)
	time.Sleep(500 * time.Millisecond)
	if info := natstest.ConsumerInfo(t, e.js, "ORDERS", "decree-orders"); info.NumPending != 1 {
		t.Errorf("fetched with the socket down: %d pending, want 1", info.NumPending)
	}
	e.sock.Restart(t)
	waitFor(t, "the ack after reconnecting", func() bool { return settled(t, e.js, "ORDERS", "decree-orders", 2) == 2 })
}

const replyEndpoint = `endpoints:
  - nats: { stream: REPLIES, consumer: decree-replies, subject: decree.reply.deploy%s }
    action: reply
`

// TestAcceptanceReplyThenRedelivery: a reply is acked once decree answers
// it; the same reply redelivered (its ack lost) is refused -32602 by
// decree, and, delivered more than once, is termed and logged at info.
func TestAcceptanceReplyThenRedelivery(t *testing.T) {
	e := newEnv(t, fmt.Sprintf(replyEndpoint, ""), func(e *env) {
		st := natstest.Stream(t, e.js, "REPLIES", "decree.reply.>")
		if _, err := st.CreateConsumer(context.Background(), jetstream.ConsumerConfig{
			Durable: "decree-replies", FilterSubject: "decree.reply.deploy", AckPolicy: jetstream.AckExplicitPolicy, AckWait: 300 * time.Millisecond,
		}); err != nil {
			t.Fatal(err)
		}
	})
	terms := terminations(t, e.nc, "REPLIES", "decree-replies")
	var acks atomic.Int32
	e.in.dropAck = func() bool { return acks.Add(1) == 1 }
	natstest.Publish(t, e.js, "decree.reply.deploy", `{"to":"20261206T000000.000001Z-000001.w1","event":"approve","note":"Looks good."}`, nil)
	e.apply(t)

	if _, err := terms.NextMsg(10 * time.Second); err != nil {
		t.Fatalf("the redelivery was not termed: %v", err)
	}
	reqs := e.sock.Requests("reply")
	if len(reqs) != 2 {
		t.Fatalf("%d replies, want 2", len(reqs))
	}
	var p struct{ To, Event, Note string }
	reqs[0].Decode(t, &p)
	if p.To != "20261206T000000.000001Z-000001.w1" || p.Event != "approve" || p.Note != "Looks good." {
		t.Errorf("reply %+v", p)
	}
	if !strings.Contains(string(reqs[0].Answer), `"id"`) || !strings.Contains(string(reqs[1].Answer), "already has a reply") {
		t.Errorf("answers %s, %s", reqs[0].Answer, reqs[1].Answer)
	}
	logs := e.logs.String()
	if !strings.Contains(logs, `"level":"INFO","msg":"a redelivered reply was refused`) {
		t.Errorf("the redelivery is not logged at info:\n%s", logs)
	}
	if strings.Contains(logs, `"level":"ERROR"`) {
		t.Errorf("an error was logged:\n%s", logs)
	}
	if strings.Contains(logs, "Looks good") {
		t.Errorf("logs hold the payload:\n%s", logs)
	}
}

// TestReplyFirstDeliveryRefused: a reply decree refuses on its first
// delivery is an error, goes to dead_letter, and is termed; a payload of
// another shape is refused the same way without reaching decree.
func TestReplyFirstDeliveryRefused(t *testing.T) {
	e := newEnv(t, fmt.Sprintf(replyEndpoint, ", dead_letter: decree.reply.dead"), func(e *env) {
		natstest.Stream(t, e.js, "REPLIES", "decree.reply.deploy")
	})
	terms := terminations(t, e.nc, "REPLIES", "decree-replies")
	dead, _ := e.nc.SubscribeSync("decree.reply.dead")
	e.nc.Flush()
	e.sock.FailNext("reply", &decreetest.RPCError{Code: decreesock.CodeInvalidParams, Message: "Invalid params", Data: "the wait is not waiting"}, 1)
	natstest.Publish(t, e.js, "decree.reply.deploy", `{"to":"w","event":"approve"}`, nil)
	natstest.Publish(t, e.js, "decree.reply.deploy", `{"to":"w","event":"approve","extra":1}`, nil)
	e.apply(t)
	for i := 0; i < 2; i++ {
		if _, err := dead.NextMsg(10 * time.Second); err != nil {
			t.Fatalf("dead letter %d: %v", i, err)
		}
		if _, err := terms.NextMsg(10 * time.Second); err != nil {
			t.Fatalf("term %d: %v", i, err)
		}
	}
	if n := len(e.sock.Requests("reply")); n != 1 {
		t.Errorf("%d replies reached decree, want 1", n)
	}
	logs := e.logs.String()
	if !strings.Contains(logs, "the wait is not waiting") || !strings.Contains(logs, "a reply's payload must be") {
		t.Errorf("logs:\n%s", logs)
	}
}

func TestParseReply(t *testing.T) {
	for _, ok := range []string{`{"to":"w","event":"e"}`, `{"to":"w","event":"e","note":"n"}`, `{"to":"w","event":"e","note":null}`, " {\"event\":\"e\",\"to\":\"w\"}\n"} {
		if _, why := parseReply([]byte(ok)); why != "" {
			t.Errorf("%s refused", ok)
		}
	}
	for _, bad := range []string{``, `[]`, `"x"`, `{}`, `{"to":"w"}`, `{"to":"","event":"e"}`, `{"to":1,"event":"e"}`, `{"to":"w","event":"e","x":1}`, `{"to":"w","event":"e"} {}`, `{"to":"w","event":"e","note":2}`} {
		if _, why := parseReply([]byte(bad)); why == "" {
			t.Errorf("%s accepted", bad)
		}
	}
}

func TestIdempotencyKey(t *testing.T) {
	long := strings.Repeat("x", 250)
	cases := []struct{ id, want string }{
		{"", "nats:S:9"},
		{"abc", "nats:S:abc"},
		{long, "nats:S:" + sha(long)},
		{"café", "nats:S:" + sha("café")},
		{"a\tb", "nats:S:" + sha("a\tb")},
		{strings.Repeat("y", 248), "nats:S:" + strings.Repeat("y", 248)},
	}
	for _, c := range cases {
		if got := IdempotencyKey("S", c.id, 9); got != c.want || len(got) > 255 {
			t.Errorf("IdempotencyKey(%q) = %q, want %q", c.id, got, c.want)
		}
	}
}

func sha(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// TestApplyReload: a reload starts an added endpoint, stops a removed
// one, and applies changed params and patterns without restarting.
func TestApplyReload(t *testing.T) {
	e := newEnv(t, orders(""), func(e *env) {
		natstest.Stream(t, e.js, "ORDERS", "orders.>")
		natstest.Stream(t, e.js, "OTHER", "other.*")
	})
	e.apply(t)
	natstest.Publish(t, e.js, "orders.eu-west.created", "1", nil)
	waitFor(t, "the first", func() bool { return settled(t, e.js, "ORDERS", "decree-orders", 1) == 1 })
	first := e.in.workers["ORDERS\x00decree-orders"]

	// A new pattern, and another endpoint.
	e.cfg = e.load(t, strings.Replace(orders(""), "'^[a-z]{2}-[a-z]+$'", "'[A-Z_]+'", 1)+
		"  - nats: { stream: OTHER, consumer: decree-other, subject: other.* }\n    message: { machine: fulfil }\n")
	e.apply(t)
	if e.in.workers["ORDERS\x00decree-orders"] != first {
		t.Error("a changed pattern restarted the consumer")
	}
	natstest.Publish(t, e.js, "orders.EU_WEST.created", "2", nil)
	natstest.Publish(t, e.js, "other.x", "3", nil)
	waitFor(t, "both", func() bool {
		return settled(t, e.js, "ORDERS", "decree-orders", 2) == 2 && settled(t, e.js, "OTHER", "decree-other", 1) == 1
	})
	found := false
	for _, r := range e.sock.Requests("emit") {
		var p emitSent
		r.Decode(t, &p)
		if p.Body == "2" {
			found = p.Params["region"] == "EU_WEST"
		}
	}
	if !found {
		t.Error("the new pattern did not apply")
	}

	// The orders endpoint removed: its consumer stops fetching.
	e.cfg = e.load(t, "endpoints:\n  - nats: { stream: OTHER, consumer: decree-other, subject: other.* }\n    message: { machine: fulfil }\n")
	e.apply(t)
	if _, ok := e.in.workers["ORDERS\x00decree-orders"]; ok {
		t.Fatal("the removed endpoint still runs")
	}
	select {
	case <-first.loopDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the removed endpoint's fetch loop did not stop")
	}
	natstest.Publish(t, e.js, "orders.eu-west.created", "4", nil)
	time.Sleep(300 * time.Millisecond)
	if info := natstest.ConsumerInfo(t, e.js, "ORDERS", "decree-orders"); info.NumPending != 1 {
		t.Errorf("the removed endpoint fetched: %d pending", info.NumPending)
	}
}

// TestCreatesMissingConsumer: the durable consumer is created when
// missing, with the filter subject.
func TestCreatesMissingConsumer(t *testing.T) {
	e := newEnv(t, orders(""), func(e *env) { natstest.Stream(t, e.js, "ORDERS", "orders.>") })
	e.apply(t)
	waitFor(t, "the consumer", func() bool { return strings.Contains(e.logs.String(), "created the durable pull consumer") })
	info := natstest.ConsumerInfo(t, e.js, "ORDERS", "decree-orders")
	if info.Config.Durable != "decree-orders" || info.Config.FilterSubject != "orders.*.created" || info.Config.AckPolicy != jetstream.AckExplicitPolicy {
		t.Errorf("consumer config %+v", info.Config)
	}
}
