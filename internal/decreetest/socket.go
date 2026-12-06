package decreetest

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// Socket is a stub of decree 0.6.3's daemon socket (decree's
// docs/reference/socket.md) on <project>/.decree/daemon.sock: JSON-RPC 2.0,
// one object per line. It answers emit, reply, credits, credits.watch and
// events.subscribe as decree does, records every request, and lets a test
// make it answer an error, a duplicate, or send a credits, event or
// events.overflow notification.
type Socket struct {
	// Path is the socket.
	Path string

	ln net.Listener

	mu    sync.Mutex
	conns map[*sockConn]bool
	// machines are the machines it knows, nil for any; bounds their queue
	// bounds, a machine absent having none; queued the messages waiting.
	machines map[string]bool
	bounds   map[string]int
	queued   map[string]int
	keys     map[string]string
	replied  map[string]bool
	fail     map[string]*RPCError
	failNext map[string][]*RPCError
	delay    map[string]time.Duration
	requests []Request
	n        int
	closed   bool
	// events are every event sent, in order, for replay; truncated makes
	// the next subscribe with after answer truncated: true; cursorN
	// numbers the cursors.
	events    []StubEvent
	truncated bool
	cursorN   int
}

// StubEvent is one event the stub streamed: an `event` notification's
// params.
type StubEvent struct {
	Cursor  string          `json:"cursor"`
	Run     string          `json:"run"`
	Machine string          `json:"machine"`
	Event   json.RawMessage `json:"event"`
}

// Request is one request the socket received.
type Request struct {
	Method string
	Params json.RawMessage
	// Received is when it arrived.
	Received time.Time
	// Answer is the result or error it answered, as sent; nil until then.
	Answer json.RawMessage
	// Answered is when it was answered.
	Answered time.Time
}

// Decode decodes the request's params into v.
func (r Request) Decode(t testing.TB, v any) {
	t.Helper()
	if err := json.Unmarshal(r.Params, v); err != nil {
		t.Fatalf("params %s: %v", r.Params, err)
	}
}

// RPCError is an error the socket answers.
type RPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

type sockConn struct {
	c   net.Conn
	wmu sync.Mutex
	// watch are the machines it watches: nil before credits.watch, empty
	// for every machine.
	watch map[string]bool
	// events are the machines its event subscription keeps: nil with no
	// subscription, empty for every machine.
	events map[string]bool
}

// ServeSocket serves the stub socket in projectDir's .decree/ until the
// test ends. machines are the machines it knows; with none it knows any.
func ServeSocket(t testing.TB, projectDir string, machines ...string) *Socket {
	t.Helper()
	dir := filepath.Join(projectDir, ".decree")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	s := &Socket{
		Path:     filepath.Join(dir, "daemon.sock"),
		conns:    map[*sockConn]bool{},
		bounds:   map[string]int{},
		queued:   map[string]int{},
		keys:     map[string]string{},
		replied:  map[string]bool{},
		fail:     map[string]*RPCError{},
		failNext: map[string][]*RPCError{},
		delay:    map[string]time.Duration{},
	}
	if len(machines) > 0 {
		s.machines = map[string]bool{}
		for _, m := range machines {
			s.machines[m] = true
		}
	}
	s.listen(t)
	t.Cleanup(s.Close)
	return s
}

func (s *Socket) listen(t testing.TB) {
	t.Helper()
	os.Remove(s.Path)
	ln, err := net.Listen("unix", s.Path)
	if err != nil {
		t.Fatalf("stub socket: %v", err)
	}
	s.mu.Lock()
	s.ln, s.closed = ln, false
	s.mu.Unlock()
	go s.accept(ln)
}

func (s *Socket) accept(ln net.Listener) {
	for {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		sc := &sockConn{c: c}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			c.Close()
			return
		}
		s.conns[sc] = true
		s.mu.Unlock()
		go s.serve(sc)
	}
}

// Close stops serving and drops every connection, as a daemon that exits.
func (s *Socket) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	ln := s.ln
	conns := s.conns
	s.conns = map[*sockConn]bool{}
	s.mu.Unlock()
	ln.Close()
	for c := range conns {
		c.c.Close()
	}
	os.Remove(s.Path)
}

// Restart serves the socket again after Close, keeping what was queued.
func (s *Socket) Restart(t testing.TB) {
	t.Helper()
	s.listen(t)
}

// SetQueue sets a machine's queue bound, as `queue: n` in its machine.yml.
func (s *Socket) SetQueue(machine string, bound int) {
	s.mu.Lock()
	s.bounds[machine] = bound
	s.mu.Unlock()
	s.notify([]string{machine})
}

// Queued is how many messages wait for machine.
func (s *Socket) Queued(machine string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.queued[machine]
}

// Claim takes one waiting message of machine, as the daemon claiming it,
// and notifies the watchers.
func (s *Socket) Claim(machine string) {
	s.mu.Lock()
	if s.queued[machine] > 0 {
		s.queued[machine]--
	}
	s.mu.Unlock()
	s.notify([]string{machine})
}

// Fail makes every later call of method answer err, until Fail(method,
// nil).
func (s *Socket) Fail(method string, err *RPCError) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err == nil {
		delete(s.fail, method)
		return
	}
	s.fail[method] = err
}

// FailNext makes the next n calls of method answer err, then answer as
// before.
func (s *Socket) FailNext(method string, err *RPCError, n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := 0; i < n; i++ {
		s.failNext[method] = append(s.failNext[method], err)
	}
}

// SetDelay makes every later call of method wait d before it answers.
func (s *Socket) SetDelay(method string, d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.delay[method] = d
}

// SendCredits sends every watcher of the machines a credits notification
// with these values (nil is null), and removed, as decree does.
func (s *Socket) SendCredits(machines map[string]*int64, removed ...string) {
	type out struct {
		c *sockConn
		p map[string]any
	}
	var sends []out
	s.mu.Lock()
	for _, c := range s.watchers() {
		p := map[string]any{"machines": filterCredits(machines, c.watch)}
		if len(removed) > 0 {
			p["removed"] = removed
		}
		sends = append(sends, out{c, p})
	}
	s.mu.Unlock()
	for _, o := range sends {
		o.c.send(map[string]any{"jsonrpc": "2.0", "method": "credits", "params": o.p})
	}
}

// Requests returns the requests of method received so far, in order.
func (s *Socket) Requests(method string) []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Request
	for _, r := range s.requests {
		if r.Method == method {
			out = append(out, r)
		}
	}
	return out
}

// Watchers is how many connections watch credits.
func (s *Socket) Watchers() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.watchers())
}

func (s *Socket) watchers() []*sockConn {
	var out []*sockConn
	for c := range s.conns {
		if c.watch != nil {
			out = append(out, c)
		}
	}
	return out
}

func filterCredits(m map[string]*int64, watch map[string]bool) map[string]*int64 {
	out := map[string]*int64{}
	for k, v := range m {
		if len(watch) == 0 || watch[k] {
			out[k] = v
		}
	}
	return out
}

// credit is a machine's credits now. s.mu is held.
func (s *Socket) credit(m string) *int64 {
	b, ok := s.bounds[m]
	if !ok {
		return nil
	}
	n := int64(max(b-s.queued[m], 0))
	return &n
}

// notify sends the watchers of machines their credits now.
func (s *Socket) notify(machines []string) {
	s.mu.Lock()
	vals := map[string]*int64{}
	for _, m := range machines {
		vals[m] = s.credit(m)
	}
	s.mu.Unlock()
	s.SendCredits(vals)
}

func (c *sockConn) send(v any) {
	line, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	c.wmu.Lock()
	defer c.wmu.Unlock()
	c.c.SetWriteDeadline(time.Now().Add(time.Second))
	c.c.Write(append(line, '\n'))
}

func (s *Socket) serve(c *sockConn) {
	defer func() {
		c.c.Close()
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
	}()
	sc := bufio.NewScanner(c.c)
	sc.Buffer(nil, 16<<20)
	for sc.Scan() {
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
			c.send(map[string]any{"jsonrpc": "2.0", "id": nil, "error": RPCError{Code: -32700, Message: "Parse error"}})
			continue
		}
		// A request is recorded as it arrives, and its answer once sent.
		s.mu.Lock()
		d := s.delay[req.Method]
		i := len(s.requests)
		s.requests = append(s.requests, Request{Method: req.Method, Params: req.Params, Received: time.Now()})
		s.mu.Unlock()
		if d > 0 {
			time.Sleep(d)
		}
		result, rerr, changed := s.answer(c, req.Method, req.Params)
		resp := map[string]any{"jsonrpc": "2.0", "id": req.ID}
		var answer any = result
		if rerr != nil {
			resp["error"] = rerr
			answer = rerr
		} else {
			resp["result"] = result
		}
		raw, _ := json.Marshal(answer)
		s.mu.Lock()
		s.requests[i].Answer = raw
		s.requests[i].Answered = time.Now()
		s.mu.Unlock()
		if len(req.ID) > 0 {
			c.send(resp)
		}
		if req.Method == "events.subscribe" && rerr == nil {
			s.replay(c, req.Params)
		}
		if changed != "" {
			s.notify([]string{changed})
		}
	}
}

// answer runs one method, and names the machine whose credits changed.
func (s *Socket) answer(c *sockConn, method string, raw json.RawMessage) (any, *RPCError, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if q := s.failNext[method]; len(q) > 0 {
		s.failNext[method] = q[1:]
		return nil, q[0], ""
	}
	if e, ok := s.fail[method]; ok {
		return nil, e, ""
	}
	invalid := func(format string, args ...any) *RPCError {
		return &RPCError{Code: -32602, Message: "Invalid params", Data: fmt.Sprintf(format, args...)}
	}
	switch method {
	case "emit":
		var p struct {
			Machine        string         `json:"machine"`
			Params         map[string]any `json:"params"`
			Body           *string        `json:"body"`
			IdempotencyKey string         `json:"idempotency_key"`
			Traceparent    string         `json:"traceparent"`
			Tracestate     string         `json:"tracestate"`
		}
		if err := json.Unmarshal(raw, &p); err != nil {
			return nil, invalid("%v", err), ""
		}
		if p.Machine == "" {
			return nil, invalid("no machine: give `machine`, or a `message` whose frontmatter names one"), ""
		}
		if s.machines != nil && !s.machines[p.Machine] {
			return nil, invalid("unknown machine `%s`", p.Machine), ""
		}
		if k := p.IdempotencyKey; k != "" {
			if id, ok := s.keys[k]; ok {
				return map[string]any{"id": id, "duplicate": true}, nil, ""
			}
		}
		if b, ok := s.bounds[p.Machine]; ok && s.queued[p.Machine] >= b {
			return nil, &RPCError{Code: -32001, Message: "Queue full", Data: map[string]any{"machine": p.Machine, "queue": b}}, ""
		}
		s.n++
		id := fmt.Sprintf("20261206T000000.%06dZ-%06x", s.n, s.n)
		if p.IdempotencyKey != "" {
			s.keys[p.IdempotencyKey] = id
		}
		s.queued[p.Machine]++
		return map[string]any{"id": id}, nil, p.Machine
	case "reply":
		var p struct {
			To    string  `json:"to"`
			Event string  `json:"event"`
			Note  *string `json:"note"`
		}
		if err := json.Unmarshal(raw, &p); err != nil || p.To == "" || p.Event == "" {
			return nil, invalid("reply takes `to` and `event`"), ""
		}
		if s.replied[p.To] {
			return nil, invalid("the wait `%s` already has a reply", p.To), ""
		}
		s.replied[p.To] = true
		s.n++
		return map[string]any{"id": fmt.Sprintf("20261206T000001.%06dZ-%06x", s.n, s.n)}, nil, ""
	case "credits", "credits.watch":
		var p struct {
			Machines []string `json:"machines"`
		}
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &p); err != nil {
				return nil, invalid("%v", err), ""
			}
		}
		watch := map[string]bool{}
		out := map[string]*int64{}
		for _, m := range p.Machines {
			if s.machines != nil && !s.machines[m] {
				return nil, invalid("unknown machine `%s`", m), ""
			}
			watch[m] = true
			out[m] = s.credit(m)
		}
		if len(p.Machines) == 0 {
			for m := range s.machines {
				out[m] = s.credit(m)
			}
		}
		if method == "credits.watch" {
			c.watch = watch
		}
		return map[string]any{"machines": out}, nil, ""
	case "wake":
		return map[string]any{}, nil, ""
	case "events.subscribe":
		var p struct {
			After    *string  `json:"after"`
			Machines []string `json:"machines"`
		}
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &p); err != nil {
				return nil, invalid("%v", err), ""
			}
		}
		filter := map[string]bool{}
		for _, m := range p.Machines {
			if s.machines != nil && !s.machines[m] {
				return nil, invalid("unknown machine `%s`", m), ""
			}
			filter[m] = true
		}
		c.events = filter
		res := map[string]any{"cursor": s.cursorNow()}
		if p.After != nil {
			res["cursor"] = *p.After
			if s.truncated {
				res["truncated"] = true
				s.truncated = false
			}
		}
		return res, nil, ""
	}
	return nil, &RPCError{Code: -32601, Message: "Method not found"}, ""
}

// cursorNow is the position now: the last event's cursor, or one before
// every event. s.mu is held.
func (s *Socket) cursorNow() string {
	if len(s.events) == 0 {
		return cursorAt(0)
	}
	return s.events[len(s.events)-1].Cursor
}

// cursorAt is the n-th cursor: fixed width, so they sort as strings.
func cursorAt(n int) string {
	return fmt.Sprintf("2026-12-05T08:07:40.%06dZ", n)
}

// replay sends c, after its subscribe's result, every event at or after
// the subscribe's `after` (repeating the one at the cursor, as decree's
// at-least-once replay may) that its machines keep.
func (s *Socket) replay(c *sockConn, raw json.RawMessage) {
	var p struct {
		After *string `json:"after"`
	}
	json.Unmarshal(raw, &p)
	if p.After == nil {
		return
	}
	s.mu.Lock()
	var out []StubEvent
	filter := c.events
	for _, e := range s.events {
		if e.Cursor >= *p.After && (len(filter) == 0 || filter[e.Machine]) {
			out = append(out, e)
		}
	}
	s.mu.Unlock()
	for _, e := range out {
		c.send(map[string]any{"jsonrpc": "2.0", "method": "event", "params": e})
	}
}

// SendEvent streams one event of run, whose root run's machine is
// machine, to every subscriber whose machines keep it, with the next
// cursor, and keeps it for replay. event is the line as decree writes it.
func (s *Socket) SendEvent(machine, run string, event string) StubEvent {
	s.mu.Lock()
	s.cursorN++
	e := StubEvent{Cursor: cursorAt(s.cursorN), Run: run, Machine: machine, Event: json.RawMessage(event)}
	s.events = append(s.events, e)
	var subs []*sockConn
	for c := range s.conns {
		if c.events != nil && (len(c.events) == 0 || c.events[machine]) {
			subs = append(subs, c)
		}
	}
	s.mu.Unlock()
	for _, c := range subs {
		c.send(map[string]any{"jsonrpc": "2.0", "method": "event", "params": e})
	}
	return e
}

// EventLine is a run's event line as decree writes it: seq, type and ts as
// given.
func EventLine(run, machine string, seq int, typ, ts string) string {
	return fmt.Sprintf(`{"v":1,"seq":%d,"ts":%q,"type":%q,"run_id":%q,"machine":%q,"trigger":"emit","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736"}`, seq, ts, typ, run, machine)
}

// SendOverflow sends every subscriber events.overflow with cursor, and
// ends its subscription, as decree does for a client that fell behind.
func (s *Socket) SendOverflow(cursor string) {
	s.mu.Lock()
	var subs []*sockConn
	for c := range s.conns {
		if c.events != nil {
			subs = append(subs, c)
			c.events = nil
		}
	}
	s.mu.Unlock()
	for _, c := range subs {
		c.send(map[string]any{"jsonrpc": "2.0", "method": "events.overflow", "params": map[string]any{"cursor": cursor}})
	}
}

// Truncate makes the next events.subscribe with `after` answer
// "truncated": true, as decree does when pruning removed events past the
// cursor.
func (s *Socket) Truncate() {
	s.mu.Lock()
	s.truncated = true
	s.mu.Unlock()
}

// Subscribers is how many connections hold an event subscription.
func (s *Socket) Subscribers() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for c := range s.conns {
		if c.events != nil {
			n++
		}
	}
	return n
}
