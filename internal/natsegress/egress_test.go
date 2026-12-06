//go:build unix

package natsegress

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/decreetest"
	"github.com/jtmckay/decree-go/internal/natstest"
)

const (
	run      = "20261205T060511.812166Z-611573"
	runToken = "20261205T060511_812166Z-611573"
)

// logBuffer is a log sink safe for concurrent writes.
type logBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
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

// fixture is a NATS server with a stream covering decree.runs.>, and the
// stub socket of a project with machines fulfil and notify.
type fixture struct {
	ns   *natstest.Server
	js   jetstream.JetStream
	sock *decreetest.Socket
	cfg  *config.Config
	logs *logBuffer
}

func newFixture(t *testing.T, egress config.NATSEgress) *fixture {
	t.Helper()
	ns := natstest.Run(t)
	_, js := ns.Connect(t)
	natstest.Stream(t, js, "RUNS", "decree.runs.>")
	return &fixture{
		ns:   ns,
		js:   js,
		sock: decreetest.ServeSocket(t, t.TempDir(), "fulfil", "notify"),
		cfg:  &config.Config{NATS: &config.NATS{URL: ns.URL, Egress: &egress}},
		logs: &logBuffer{},
	}
}

// running is an egress whose Run runs until stop.
type running struct {
	*Egress
	cancel context.CancelFunc
	done   chan struct{}
}

func (r *running) stop() {
	r.cancel()
	<-r.done
	r.Close()
}

// start starts an egress and waits until it subscribed.
func (f *fixture) start(t *testing.T) *running {
	t.Helper()
	subs := len(f.sock.Requests("events.subscribe"))
	e, err := New(context.Background(), f.cfg, f.sock.Path, slog.New(slog.NewJSONHandler(f.logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	e.storeInterval = 20 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	r := &running{Egress: e, cancel: cancel, done: make(chan struct{})}
	go func() { defer close(r.done); e.Run(ctx) }()
	t.Cleanup(func() {
		select {
		case <-r.done:
		default:
			r.stop()
		}
	})
	waitFor(t, "a subscribe", func() bool {
		return len(f.sock.Requests("events.subscribe")) > subs && f.sock.Subscribers() > 0
	})
	return r
}

// stored is the message of the stream's sequence seq.
type stored struct {
	subject string
	header  nats.Header
	data    string
}

// messages are the stream's messages, in order.
func (f *fixture) messages(t *testing.T) []stored {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := f.js.Stream(ctx, "RUNS")
	if err != nil {
		t.Fatal(err)
	}
	info, err := st.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var out []stored
	for seq := info.State.FirstSeq; info.State.Msgs > 0 && seq <= info.State.LastSeq; seq++ {
		m, err := st.GetMsg(ctx, seq)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, stored{m.Subject, m.Header, string(m.Data)})
	}
	return out
}

func (f *fixture) waitMessages(t *testing.T, n int) []stored {
	t.Helper()
	var got []stored
	waitFor(t, fmt.Sprintf("%d messages", n), func() bool {
		got = f.messages(t)
		return len(got) >= n
	})
	return got
}

// subscribeParams are the params of the i-th events.subscribe.
func (f *fixture) subscribeParams(t *testing.T, i int) (after *string, machines []string) {
	t.Helper()
	var p struct {
		After    *string  `json:"after"`
		Machines []string `json:"machines"`
	}
	f.sock.Requests("events.subscribe")[i].Decode(t, &p)
	return p.After, p.Machines
}

func ts(seq int) string { return fmt.Sprintf("2026-12-05T06:05:%02d.000Z", 10+seq) }

// TestAcceptanceEventsPublished: three events of a fulfil run arrive on
// decree.runs.fulfil.<run, '.' as '_'>.<type>, in seq order, with
// Nats-Msg-Id and ce-id <run>:<seq>, ce-subject the run id unencoded,
// and the event exactly as decree wrote it.
func TestAcceptanceEventsPublished(t *testing.T) {
	f := newFixture(t, config.NATSEgress{Project: "shop"})
	f.start(t)
	types := []string{"transition", "script", "run_finished"}
	var lines []string
	for i, typ := range types {
		line := decreetest.EventLine(run, "fulfil", i+1, typ, ts(i+1))
		lines = append(lines, line)
		f.sock.SendEvent("fulfil", run, line)
	}
	got := f.waitMessages(t, 3)
	if len(got) != 3 {
		t.Fatalf("%d messages, want 3", len(got))
	}
	for i, m := range got {
		seq := i + 1
		id := fmt.Sprintf("%s:%d", run, seq)
		if want := "decree.runs.fulfil." + runToken + "." + types[i]; m.subject != want {
			t.Errorf("message %d: subject %q, want %q", seq, m.subject, want)
		}
		for k, want := range map[string]string{
			"Nats-Msg-Id":    id,
			"ce-id":          id,
			"ce-source":      "shop",
			"ce-type":        "decree." + types[i],
			"ce-subject":     run,
			"ce-time":        ts(seq),
			"ce-specversion": "1.0",
		} {
			if v := m.header.Get(k); v != want {
				t.Errorf("message %d: %s %q, want %q", seq, k, v, want)
			}
		}
		if m.data != lines[i] {
			t.Errorf("message %d: data %s, want the event as written %s", seq, m.data, lines[i])
		}
	}
	if after, machines := f.subscribeParams(t, 0); after != nil || machines != nil {
		t.Errorf("first subscribe: after %v, machines %v; want neither", after, machines)
	}
}

// TestAcceptanceRestartResumes: stopped after publishing two events, a
// restarted egress subscribes with the stored cursor as after, and a
// stream consumer sees each event once, though decree replays the second.
func TestAcceptanceRestartResumes(t *testing.T) {
	f := newFixture(t, config.NATSEgress{Project: "shop"})
	r := f.start(t)
	var second decreetest.StubEvent
	for seq := 1; seq <= 2; seq++ {
		second = f.sock.SendEvent("fulfil", run, decreetest.EventLine(run, "fulfil", seq, "transition", ts(seq)))
	}
	f.waitMessages(t, 2)
	waitFor(t, "the cursor of the second event", func() bool { return r.Cursor() == second.Cursor })
	r.stop()

	// The cursor is in the KV bucket under the project.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kv, err := f.js.KeyValue(ctx, CursorBucket)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := kv.Get(ctx, "shop")
	if err != nil || string(entry.Value()) != second.Cursor {
		t.Fatalf("stored cursor %v, %v; want %s", entry, err, second.Cursor)
	}

	f.start(t)
	after, _ := f.subscribeParams(t, 1)
	if after == nil || *after != second.Cursor {
		t.Fatalf("second subscribe: after %v, want %s", after, second.Cursor)
	}
	f.sock.SendEvent("fulfil", run, decreetest.EventLine(run, "fulfil", 3, "run_finished", ts(3)))

	// A stream consumer: each event once, in order.
	cons, err := f.js.OrderedConsumer(ctx, "RUNS", jetstream.OrderedConsumerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for len(ids) < 3 {
		batch, err := cons.FetchNoWait(10)
		if err != nil {
			t.Fatal(err)
		}
		for m := range batch.Messages() {
			ids = append(ids, m.Headers().Get("ce-id"))
		}
		if ctx.Err() != nil {
			t.Fatalf("consumer saw %v", ids)
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	got := f.messages(t)
	want := []string{run + ":1", run + ":2", run + ":3"}
	if strings.Join(ids, " ") != strings.Join(want, " ") || len(got) != 3 {
		t.Errorf("consumer saw %v (stream holds %d), want %v once each", ids, len(got), want)
	}
}

// TestAcceptanceOverflowResubscribes: on events.overflow { cursor } the
// egress subscribes again with that cursor as after, and goes on
// publishing.
func TestAcceptanceOverflowResubscribes(t *testing.T) {
	f := newFixture(t, config.NATSEgress{Project: "shop"})
	f.start(t)
	e := f.sock.SendEvent("fulfil", run, decreetest.EventLine(run, "fulfil", 1, "transition", ts(1)))
	f.waitMessages(t, 1)
	f.sock.SendOverflow(e.Cursor)
	waitFor(t, "a second subscribe", func() bool {
		return len(f.sock.Requests("events.subscribe")) == 2 && f.sock.Subscribers() == 1
	})
	after, _ := f.subscribeParams(t, 1)
	if after == nil || *after != e.Cursor {
		t.Fatalf("subscribe after the overflow: after %v, want %s", after, e.Cursor)
	}
	f.sock.SendEvent("fulfil", run, decreetest.EventLine(run, "fulfil", 2, "run_finished", ts(2)))
	// The replay repeats the first event; the duplicate window drops it.
	got := f.waitMessages(t, 2)
	time.Sleep(100 * time.Millisecond)
	if got = f.messages(t); len(got) != 2 || got[1].header.Get("ce-id") != run+":2" {
		t.Errorf("stream holds %d messages, want 2: %+v", len(got), got)
	}
	if !strings.Contains(f.logs.String(), "fell behind decree's event stream") {
		t.Errorf("no overflow record:\n%s", f.logs)
	}
}

// TestTruncatedWarns: a subscribe answered truncated: true logs a warning
// that events may be missing.
func TestTruncatedWarns(t *testing.T) {
	f := newFixture(t, config.NATSEgress{Project: "shop"})
	r := f.start(t)
	f.sock.SendEvent("fulfil", run, decreetest.EventLine(run, "fulfil", 1, "transition", ts(1)))
	f.waitMessages(t, 1)
	r.stop()
	f.sock.Truncate()
	f.start(t)
	waitFor(t, "the truncated warning", func() bool {
		return strings.Contains(f.logs.String(), `"level":"WARN","msg":"events may be missing: decree pruned them before they were published"`)
	})
}

// TestAcceptanceMachinesFilter: with machines: [fulfil], the subscribe
// names fulfil, and only the fulfil run's events are published.
func TestAcceptanceMachinesFilter(t *testing.T) {
	f := newFixture(t, config.NATSEgress{Project: "shop", Machines: []string{"fulfil"}})
	f.start(t)
	const other = "20261205T060512.000001Z-aaaaaa"
	f.sock.SendEvent("notify", other, decreetest.EventLine(other, "notify", 1, "transition", ts(1)))
	f.sock.SendEvent("fulfil", run, decreetest.EventLine(run, "fulfil", 1, "transition", ts(2)))
	got := f.waitMessages(t, 1)
	time.Sleep(100 * time.Millisecond)
	got = f.messages(t)
	if len(got) != 1 || !strings.HasPrefix(got[0].subject, "decree.runs.fulfil.") {
		t.Errorf("published %+v, want only the fulfil run's event", got)
	}
	if _, machines := f.subscribeParams(t, 0); len(machines) != 1 || machines[0] != "fulfil" {
		t.Errorf("subscribe machines %v, want [fulfil]", machines)
	}
}

// TestAcceptanceNoStream: with no stream covering decree.runs.>, New
// fails naming the subject. A stream of a narrower subject does not
// cover it.
func TestAcceptanceNoStream(t *testing.T) {
	ns := natstest.Run(t)
	_, js := ns.Connect(t)
	natstest.Stream(t, js, "FULFIL", "decree.runs.fulfil.>")
	cfg := &config.Config{NATS: &config.NATS{URL: ns.URL, Egress: &config.NATSEgress{Project: "shop"}}}
	_, err := New(context.Background(), cfg, "/nonexistent.sock", slog.New(slog.DiscardHandler))
	if err == nil || !strings.Contains(err.Error(), "no JetStream stream covers decree.runs.>") {
		t.Fatalf("New: %v, want an error naming decree.runs.>", err)
	}
}

// TestSocketRestart: when decree's socket goes away and comes back, the
// egress subscribes again from its cursor.
func TestSocketRestart(t *testing.T) {
	f := newFixture(t, config.NATSEgress{Project: "shop"})
	f.start(t)
	e := f.sock.SendEvent("fulfil", run, decreetest.EventLine(run, "fulfil", 1, "transition", ts(1)))
	f.waitMessages(t, 1)
	f.sock.Close()
	f.sock.Restart(t)
	waitFor(t, "a second subscribe", func() bool { return f.sock.Subscribers() == 1 })
	after, _ := f.subscribeParams(t, 1)
	if after == nil || *after != e.Cursor {
		t.Errorf("subscribe after the restart: after %v, want %s", after, e.Cursor)
	}
}

// TestPublishRetries: a publish that finds no stream is tried again until
// one covers the subject, and nothing after it is published first.
func TestPublishRetries(t *testing.T) {
	f := newFixture(t, config.NATSEgress{Project: "shop"})
	f.start(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := f.js.DeleteStream(ctx, "RUNS"); err != nil {
		t.Fatal(err)
	}
	f.sock.SendEvent("fulfil", run, decreetest.EventLine(run, "fulfil", 1, "transition", ts(1)))
	f.sock.SendEvent("fulfil", run, decreetest.EventLine(run, "fulfil", 2, "run_finished", ts(2)))
	waitFor(t, "a failed publish", func() bool { return strings.Contains(f.logs.String(), "cannot publish an event") })
	natstest.Stream(t, f.js, "RUNS", "decree.>")
	got := f.waitMessages(t, 2)
	if got[0].header.Get("ce-id") != run+":1" || got[1].header.Get("ce-id") != run+":2" {
		t.Errorf("published %v then %v, want seq 1 then 2", got[0].header.Get("ce-id"), got[1].header.Get("ce-id"))
	}
}

func TestCovers(t *testing.T) {
	for _, tc := range []struct {
		filter, subject string
		want            bool
	}{
		{"decree.runs.>", "decree.runs.>", true},
		{"decree.>", "decree.runs.>", true},
		{">", "decree.runs.>", true},
		{"*.runs.>", "decree.runs.>", true},
		{"decree.runs.fulfil.>", "decree.runs.>", false},
		{"decree.runs.*", "decree.runs.>", false},
		{"decree.runs", "decree.runs.>", false},
		{"decree.runs.*.*.*", "decree.runs.>", false},
		{"decree.runs.a", "decree.runs.a", true},
		{"decree.*.a", "decree.runs.a", true},
		{"decree.runs.a", "decree.runs.*", false},
		{"other.>", "decree.runs.>", false},
	} {
		if got := Covers(tc.filter, tc.subject); got != tc.want {
			t.Errorf("Covers(%q, %q) = %v, want %v", tc.filter, tc.subject, got, tc.want)
		}
	}
}

func TestMessageRefuses(t *testing.T) {
	cfg := config.NATSEgress{Project: "shop", SubjectPrefix: "acme"}
	ok := Notification{Run: run, Machine: "comfy_image", Event: json.RawMessage(decreetest.EventLine(run, "comfy_image", 4, "run_finished", ts(4)))}
	m, err := Message(cfg, ok)
	if err != nil {
		t.Fatal(err)
	}
	if want := "acme.runs.comfy_image." + runToken + ".run_finished"; m.Subject != want {
		t.Errorf("subject %q, want %q", m.Subject, want)
	}
	for name, n := range map[string]Notification{
		"not an object":       {Run: run, Machine: "fulfil", Event: json.RawMessage(`[1]`)},
		"no seq":              {Run: run, Machine: "fulfil", Event: json.RawMessage(`{"type":"script","ts":"x"}`)},
		"no ts":               {Run: run, Machine: "fulfil", Event: json.RawMessage(`{"seq":1,"type":"script"}`)},
		"no type":             {Run: run, Machine: "fulfil", Event: json.RawMessage(`{"seq":1,"ts":"x"}`)},
		"run with _":          {Run: "a_b", Machine: "fulfil", Event: ok.Event},
		"machine with a dot":  {Run: run, Machine: "a.b", Event: ok.Event},
		"machine with a star": {Run: run, Machine: "*", Event: ok.Event},
		"no machine":          {Run: run, Event: ok.Event},
	} {
		if _, err := Message(cfg, n); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}
