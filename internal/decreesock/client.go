// Package decreesock is decree-go's client of the decree daemon's socket,
// .decree/daemon.sock (SPEC.md §4, §5): JSON-RPC 2.0, one object per line,
// as decree 0.6.3's docs/reference/socket.md describes it. It keeps one
// connection, reconnects with backoff when it drops, renews its credit
// watch after reconnecting, and holds the per-machine credit gate that
// every front door draws from.
package decreesock

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// Name is the socket's file name in a project's .decree/.
const Name = "daemon.sock"

// Path is the socket of the project in projectDir.
func Path(projectDir string) string {
	return filepath.Join(projectDir, ".decree", Name)
}

// Defaults of SPEC.md §4.
const (
	// DefaultCallTimeout bounds each call: a call with no answer by then
	// is a 503, and its credit is returned.
	DefaultCallTimeout = 10 * time.Second
	// DefaultMaxInFlight bounds the emits in flight for a machine whose
	// credits are null (it has no queue bound).
	DefaultMaxInFlight = 64
)

// Reconnect backoff, and the longest line read.
const (
	minBackoff = 100 * time.Millisecond
	maxBackoff = 5 * time.Second
	// maxLine is the longest line decree accepts; it sends none longer.
	maxLine = 16 << 20
)

// JSON-RPC error codes decree answers (socket.md, Errors).
const (
	CodeInvalidParams = -32602
	CodeQueueFull     = -32001
	CodeInternal      = -32603
)

var (
	// ErrNotConnected is a call made, or cut short, while no connection
	// is up. Nothing is known to be queued.
	ErrNotConnected = errors.New("not connected to the decree daemon's socket")
	// ErrTimeout is a call with no answer within the call timeout.
	ErrTimeout = errors.New("no answer from the decree daemon's socket in time")
	// ErrNoCredits is an emit refused by the credit gate: the machine has
	// no credits left, or no count is known for it yet.
	ErrNoCredits = errors.New("the machine's queue has no room")
)

// RPCError is a JSON-RPC error response.
type RPCError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *RPCError) Error() string {
	return fmt.Sprintf("decree socket: %d %s: %s", e.Code, e.Message, e.Text())
}

// Text is what decree says failed: data when it is a string (the message
// `decree` would print), else the error's message.
func (e *RPCError) Text() string {
	var s string
	if len(e.Data) > 0 && json.Unmarshal(e.Data, &s) == nil && s != "" {
		return s
	}
	return e.Message
}

// IsCode reports whether err is an RPCError with code.
func IsCode(err error, code int) bool {
	var re *RPCError
	return errors.As(err, &re) && re.Code == code
}

// EmitParams are the params of `emit` in its machine form.
type EmitParams struct {
	Machine string `json:"machine"`
	// Params are JSON values of the types the machine's data gives them.
	Params         map[string]any `json:"params,omitempty"`
	Body           string         `json:"body"`
	IdempotencyKey string         `json:"idempotency_key,omitempty"`
	Traceparent    string         `json:"traceparent,omitempty"`
	Tracestate     string         `json:"tracestate,omitempty"`
}

// EmitResult is the result of `emit`.
type EmitResult struct {
	ID string `json:"id"`
	// Duplicate is whether the idempotency key was taken within 24 hours,
	// so nothing was queued and ID is the first message's.
	Duplicate bool `json:"duplicate,omitempty"`
}

// ReplyParams are the params of `reply`.
type ReplyParams struct {
	To          string  `json:"to"`
	Event       string  `json:"event"`
	Note        *string `json:"note,omitempty"`
	Traceparent string  `json:"traceparent,omitempty"`
	Tracestate  string  `json:"tracestate,omitempty"`
}

// ReplyResult is the result of `reply`.
type ReplyResult struct {
	ID string `json:"id"`
}

// credit is one machine's count: n when bounded, else no bound.
type credit struct {
	bounded bool
	n       int64
}

// Client is the one connection to a project's socket. Its zero value is
// not usable; use New, then Run.
type Client struct {
	path string
	// Logger receives connection changes and failed watches.
	Logger *slog.Logger
	// CallTimeout bounds each call; DefaultCallTimeout unless set before
	// Run.
	CallTimeout time.Duration

	started time.Time

	// wmu serializes writes on the connection.
	wmu sync.Mutex

	mu sync.Mutex
	// conn is the connection while connected, and gen counts connections,
	// so a credit taken on one is not settled against the next's counts.
	conn      net.Conn
	gen       uint64
	connected bool
	since     time.Time
	nextID    uint64
	pending   map[uint64]chan response
	// watch are the machines to watch, sorted; credits their counts, a
	// machine absent until the daemon has told one.
	watch       []string
	credits     map[string]credit
	inflight    map[string]int
	maxInFlight int
	// ready is whether the current connection's credit watch succeeded
	// (or there is nothing to watch); retrying is the connection whose
	// failed watch is being retried, 0 for none.
	ready    bool
	retrying uint64
	// changed is closed, and replaced, whenever the counts, the credits
	// in flight or the connection's state change.
	changed chan struct{}
}

type response struct {
	result json.RawMessage
	err    error
}

// New is a client of the socket at path. It connects once Run runs.
func New(path string) *Client {
	return &Client{
		path:        path,
		Logger:      slog.Default(),
		CallTimeout: DefaultCallTimeout,
		started:     time.Now(),
		pending:     map[uint64]chan response{},
		credits:     map[string]credit{},
		inflight:    map[string]int{},
		maxInFlight: DefaultMaxInFlight,
		changed:     make(chan struct{}),
	}
}

// signal wakes every waiter on Changed. c.mu is held.
func (c *Client) signal() {
	close(c.changed)
	c.changed = make(chan struct{})
}

// Changed is closed at the next change of the credit counts, the credits
// in flight, or the connection's state: a sender waiting for credits
// waits on it, then looks again.
func (c *Client) Changed() <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.changed
}

// Ready reports whether the client is connected and its credit watch
// has succeeded on this connection, so the gate holds decree's counts.
// With no machine to watch, connected is ready.
func (c *Client) Ready() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connected && c.ready
}

// SocketPath is the socket the client connects to.
func (c *Client) SocketPath() string { return c.path }

// Started is when the client was made: the start of the health grace
// period.
func (c *Client) Started() time.Time { return c.started }

// State reports whether the client is connected, and since when it has
// been in that state (zero before the first connection).
func (c *Client) State() (connected bool, since time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connected, c.since
}

// SetMaxInFlight sets the bound of emits in flight for a machine whose
// credits are null. n < 1 is DefaultMaxInFlight.
func (c *Client) SetMaxInFlight(n int) {
	if n < 1 {
		n = DefaultMaxInFlight
	}
	c.mu.Lock()
	c.maxInFlight = n
	c.mu.Unlock()
}

// Watch sets the machines whose credits the client keeps: every machine
// an endpoint names. When connected, a change is sent at once and Watch
// returns once decree answered it (at most CallTimeout), so the gate
// knows a machine a reload added; the watch is renewed after each
// reconnect.
func (c *Client) Watch(machines []string) {
	ms := slices.Clone(machines)
	slices.Sort(ms)
	ms = slices.Compact(ms)
	c.mu.Lock()
	changed := !slices.Equal(ms, c.watch)
	c.watch = ms
	gen, connected := c.gen, c.connected
	if changed && len(ms) == 0 {
		c.ready = true
		c.signal()
	}
	c.mu.Unlock()
	if changed && connected {
		c.renewWatch(gen)
	}
}

// Available is a machine's credits left for an emit now: ok is false when
// no count is known; bounded is false when the machine has no queue
// bound, and n is then what max_in_flight leaves.
func (c *Client) Available(machine string) (n int64, bounded, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	cr, ok := c.credits[machine]
	if !ok {
		return 0, false, false
	}
	if cr.bounded {
		return max(cr.n-int64(c.inflight[machine]), 0), true, true
	}
	return int64(max(c.maxInFlight-c.inflight[machine], 0)), false, true
}

// Run connects to the socket and keeps the connection up, reconnecting
// with backoff, until ctx is done.
func (c *Client) Run(ctx context.Context) {
	backoff := minBackoff
	var d net.Dialer
	failing := false
	for {
		conn, err := d.DialContext(ctx, "unix", c.path)
		if err == nil {
			failing = false
			c.serve(ctx, conn)
			backoff = minBackoff
		} else if ctx.Err() == nil && !failing {
			failing = true
			c.Logger.Warn("cannot connect to decree's socket; retrying", "socket", c.path, "error", err.Error())
		}
		t := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

// serve runs one connection until it drops or ctx is done.
func (c *Client) serve(ctx context.Context, conn net.Conn) {
	c.mu.Lock()
	c.gen++
	gen := c.gen
	c.conn, c.connected, c.since = conn, true, time.Now()
	c.credits = map[string]credit{}
	c.ready = len(c.watch) == 0
	c.signal()
	c.mu.Unlock()
	c.Logger.Info("connected to decree's socket", "socket", c.path)

	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
		case <-done:
		}
		conn.Close()
	}()
	go c.renewWatch(gen)
	err := c.read(conn)
	close(done)

	c.mu.Lock()
	c.conn, c.connected, c.since = nil, false, time.Now()
	c.credits = map[string]credit{}
	c.ready = false
	c.signal()
	pending := c.pending
	c.pending = map[uint64]chan response{}
	c.mu.Unlock()
	for _, ch := range pending {
		ch <- response{err: ErrNotConnected}
	}
	if ctx.Err() == nil {
		c.Logger.Warn("lost the connection to decree's socket; reconnecting", "socket", c.path, "error", errText(err))
	}
}

func errText(err error) string {
	if err == nil {
		return "closed by the daemon"
	}
	return err.Error()
}

// incoming is a response or a notification.
type incoming struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
	Result json.RawMessage `json:"result"`
	Error  *RPCError       `json:"error"`
}

// read reads the connection until it fails, and routes each line.
func (c *Client) read(conn net.Conn) error {
	sc := bufio.NewScanner(conn)
	sc.Buffer(make([]byte, 0, 64<<10), maxLine)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 || line[0] != '{' {
			// Blank lines are allowed; a batch is never sent to a client
			// that sends none.
			continue
		}
		var m incoming
		if err := json.Unmarshal(line, &m); err != nil {
			c.Logger.Warn("unreadable line from decree's socket", "error", err.Error())
			continue
		}
		if m.Method != "" && (len(m.ID) == 0 || string(m.ID) == "null") {
			c.notification(m.Method, m.Params)
			continue
		}
		id, err := strconv.ParseUint(string(m.ID), 10, 64)
		if err != nil {
			if m.Error != nil {
				c.Logger.Error("decree's socket refused a request", "error", m.Error.Error())
			}
			continue
		}
		c.mu.Lock()
		ch, ok := c.pending[id]
		delete(c.pending, id)
		c.mu.Unlock()
		if !ok {
			continue // its caller timed out
		}
		if m.Error != nil {
			ch <- response{err: m.Error}
		} else {
			ch <- response{result: m.Result}
		}
	}
	return sc.Err()
}

// creditsParams are the result of credits.watch and the params of the
// credits notification.
type creditsParams struct {
	Machines map[string]*int64 `json:"machines"`
	Removed  []string          `json:"removed"`
}

func (c *Client) notification(method string, raw json.RawMessage) {
	if method != "credits" {
		return
	}
	var p creditsParams
	if err := json.Unmarshal(raw, &p); err != nil {
		c.Logger.Warn("unreadable credits notification", "error", err.Error())
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.applyCredits(p)
}

// applyCredits replaces the counts of the machines p names. c.mu is held.
func (c *Client) applyCredits(p creditsParams) {
	for m, n := range p.Machines {
		if n == nil {
			c.credits[m] = credit{}
		} else {
			c.credits[m] = credit{bounded: true, n: *n}
		}
	}
	for _, m := range p.Removed {
		delete(c.credits, m)
	}
	c.signal()
}

// renewWatch sends credits.watch for the watched machines on connection
// gen, and takes its result as their counts. When it fails (a timeout, an
// error), it is retried with backoff (100 ms, doubling to 5 s) while
// connection gen stays up; until it succeeds the client is not Ready and
// the gate refuses every emit.
func (c *Client) renewWatch(gen uint64) {
	if c.tryWatch(gen) {
		return
	}
	c.mu.Lock()
	if c.retrying == gen || c.gen != gen || !c.connected {
		c.mu.Unlock()
		return
	}
	c.retrying = gen
	c.mu.Unlock()
	go c.retryWatch(gen)
}

// retryWatch retries the watch of connection gen until it succeeds or
// the connection ends.
func (c *Client) retryWatch(gen uint64) {
	defer func() {
		c.mu.Lock()
		if c.retrying == gen {
			c.retrying = 0
		}
		c.mu.Unlock()
	}()
	backoff := minBackoff
	for {
		time.Sleep(backoff)
		c.mu.Lock()
		live := c.connected && c.gen == gen
		c.mu.Unlock()
		if !live {
			return
		}
		c.Logger.Info("retrying credits.watch", "socket", c.path)
		if c.tryWatch(gen) {
			return
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

// tryWatch sends credits.watch once on connection gen, and reports
// whether it succeeded. When the daemon does not know one of the
// machines, it watches every machine instead, so the others are still
// counted.
func (c *Client) tryWatch(gen uint64) bool {
	c.mu.Lock()
	machines := c.watch
	c.mu.Unlock()
	if len(machines) == 0 {
		c.mu.Lock()
		if c.gen == gen && c.connected {
			c.ready = true
			c.signal()
		}
		c.mu.Unlock()
		return true
	}
	var res creditsParams
	err := c.call(context.Background(), gen, "credits.watch", map[string]any{"machines": machines}, &res)
	if IsCode(err, CodeInvalidParams) {
		c.Logger.Warn("decree does not know a machine an endpoint names; watching every machine", "error", err.Error())
		err = c.call(context.Background(), gen, "credits.watch", map[string]any{}, &res)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.gen != gen || !c.connected {
		return true // the connection is gone; the next one watches anew
	}
	if err != nil {
		c.Logger.Error("credits.watch failed; every emit is refused until it succeeds", "socket", c.path, "error", err.Error())
		c.ready = false
		c.signal()
		return false
	}
	c.credits = map[string]credit{}
	c.ready = true
	c.applyCredits(res)
	return true
}

type request struct {
	JSONRPC string `json:"jsonrpc"`
	ID      uint64 `json:"id"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
}

// call sends one request on connection gen (0: the current one) and waits
// for its answer, at most CallTimeout, or until ctx is done.
func (c *Client) call(ctx context.Context, gen uint64, method string, params, result any) error {
	ctx, cancel := context.WithTimeout(ctx, c.CallTimeout)
	defer cancel()
	c.mu.Lock()
	if !c.connected || (gen != 0 && gen != c.gen) {
		c.mu.Unlock()
		return ErrNotConnected
	}
	conn := c.conn
	c.nextID++
	id := c.nextID
	ch := make(chan response, 1)
	c.pending[id] = ch
	c.mu.Unlock()
	forget := func() {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
	}

	line, err := json.Marshal(request{JSONRPC: "2.0", ID: id, Method: method, Params: params})
	if err != nil {
		forget()
		return fmt.Errorf("encode %s: %w", method, err)
	}
	line = append(line, '\n')
	c.wmu.Lock()
	deadline, _ := ctx.Deadline()
	conn.SetWriteDeadline(deadline)
	_, err = conn.Write(line)
	c.wmu.Unlock()
	if err != nil {
		forget()
		// A connection that cannot be written is dropped; Run reconnects.
		conn.Close()
		if ctx.Err() != nil {
			return ErrTimeout
		}
		return fmt.Errorf("%w: %v", ErrNotConnected, err)
	}

	select {
	case r := <-ch:
		if r.err != nil {
			return r.err
		}
		if result == nil {
			return nil
		}
		if err := json.Unmarshal(r.result, result); err != nil {
			return fmt.Errorf("decode the result of %s: %w", method, err)
		}
		return nil
	case <-ctx.Done():
		forget()
		return ErrTimeout
	}
}

// outcome is how an emit that took a credit ended.
type outcome int

const (
	// queued: the message is in inbox/; decree's next notification
	// counts it.
	queued outcome = iota
	// notQueued: nothing was queued; the credit is returned.
	notQueued
	// full: decree said the queue is full; the count is 0 until the next
	// notification.
	full
)

// take takes up to want credits of machine for emits, without waiting,
// and returns how many it took: at least 1, or an error. Each must be
// settled once with how its emit ended.
//
// A machine's credits left are decree's latest count less its emits in
// flight; each notification replaces the count. A queued message is
// counted by the notification decree sends once it is in inbox/, which
// may come just before or just after its answer: so between the answer
// and that notification the gate may let one more emit through, which
// decree's -32001 refuses. The gate errs high for that moment, never low:
// it never refuses an emit decree has room for.
func (c *Client) take(machine string, want int) (got int, gen uint64, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.connected {
		return 0, 0, ErrNotConnected
	}
	cr, ok := c.credits[machine]
	if !ok {
		return 0, 0, ErrNoCredits
	}
	var left int64
	if cr.bounded {
		left = cr.n - int64(c.inflight[machine])
	} else {
		left = int64(c.maxInFlight - c.inflight[machine])
	}
	if left <= 0 || want < 1 {
		return 0, 0, ErrNoCredits
	}
	got = int(min(int64(want), left))
	c.inflight[machine] += got
	return got, c.gen, nil
}

// settle ends one emit that took a credit of machine on connection gen.
func (c *Client) settle(machine string, gen uint64, o outcome) {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.signal()
	if c.inflight[machine]--; c.inflight[machine] <= 0 {
		delete(c.inflight, machine)
	}
	cur, ok := c.credits[machine]
	if gen != c.gen || !ok || !cur.bounded {
		// A new connection's watch counted afresh.
		return
	}
	if o == full {
		// decree said so: 0 until a notification raises it.
		cur.n = 0
		c.credits[machine] = cur
	}
}

// Credit is one credit of a machine's gate, taken for one emit. Use it
// once: Emit, or Return when no emit will be sent.
type Credit struct {
	c       *Client
	machine string
	gen     uint64
	used    atomic.Bool
}

// TakeCredits takes up to n credits of machine at once, without waiting:
// ErrNotConnected or ErrNoCredits when it can take none. A sender that
// fetches its messages from a source (a JetStream pull consumer) takes
// them first, and fetches at most that many, so every front door draws
// from one count.
func (c *Client) TakeCredits(machine string, n int) ([]*Credit, error) {
	got, gen, err := c.take(machine, n)
	if err != nil {
		return nil, err
	}
	out := make([]*Credit, got)
	for i := range out {
		out[i] = &Credit{c: c, machine: machine, gen: gen}
	}
	return out, nil
}

// Return gives back a credit no emit used. It does nothing once the
// credit was used.
func (cr *Credit) Return() {
	if cr.used.CompareAndSwap(false, true) {
		cr.c.settle(cr.machine, cr.gen, notQueued)
	}
}

// Emit sends p, which must name the credit's machine, on the credit:
// decree's answer, an *RPCError, or ErrTimeout or ErrNotConnected when
// none came. A credit emits once; a second Emit is an error.
func (cr *Credit) Emit(ctx context.Context, p EmitParams) (EmitResult, error) {
	if !cr.used.CompareAndSwap(false, true) {
		return EmitResult{}, errors.New("decree socket: a credit emits once")
	}
	if p.Machine != cr.machine {
		cr.c.settle(cr.machine, cr.gen, notQueued)
		return EmitResult{}, fmt.Errorf("decree socket: a credit of %s cannot emit for %s", cr.machine, p.Machine)
	}
	var res EmitResult
	err := cr.c.call(ctx, 0, "emit", p, &res)
	switch {
	case err == nil && res.ID == "":
		err = errors.New("decree socket: emit answered no id")
		cr.c.settle(cr.machine, cr.gen, notQueued)
	case err == nil && !res.Duplicate:
		cr.c.settle(cr.machine, cr.gen, queued)
	case IsCode(err, CodeQueueFull):
		cr.c.settle(cr.machine, cr.gen, full)
	default:
		cr.c.settle(cr.machine, cr.gen, notQueued)
	}
	return res, err
}

// Emit queues a message through the credit gate: ErrNotConnected or
// ErrNoCredits when the gate refuses it, without waiting; else decree's
// answer, an *RPCError, or ErrTimeout or ErrNotConnected when none came.
func (c *Client) Emit(ctx context.Context, p EmitParams) (EmitResult, error) {
	credits, err := c.TakeCredits(p.Machine, 1)
	if err != nil {
		return EmitResult{}, err
	}
	return credits[0].Emit(ctx, p)
}

// Reply queues a reply to a waiting run. A reply is not counted against a
// machine's queue, so it takes no credit.
func (c *Client) Reply(ctx context.Context, p ReplyParams) (ReplyResult, error) {
	var res ReplyResult
	err := c.call(ctx, 0, "reply", p, &res)
	if err == nil && res.ID == "" {
		err = errors.New("decree socket: reply answered no id")
	}
	return res, err
}
