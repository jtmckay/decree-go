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
	}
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
}

// renewWatch sends credits.watch for the watched machines on connection
// gen, and takes its result as their counts. When the daemon does not
// know one of them, it watches every machine instead, so the others are
// still counted.
func (c *Client) renewWatch(gen uint64) {
	c.mu.Lock()
	machines := c.watch
	c.mu.Unlock()
	if len(machines) == 0 {
		return
	}
	var res creditsParams
	err := c.call(context.Background(), gen, "credits.watch", map[string]any{"machines": machines}, &res)
	if IsCode(err, CodeInvalidParams) {
		c.Logger.Warn("decree does not know a machine an endpoint names; watching every machine", "error", err.Error())
		err = c.call(context.Background(), gen, "credits.watch", map[string]any{}, &res)
	}
	if err != nil {
		c.Logger.Error("credits.watch failed", "socket", c.path, "error", err.Error())
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.gen != gen {
		return
	}
	c.credits = map[string]credit{}
	c.applyCredits(res)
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

// take takes one credit of machine for an emit, without waiting. settle
// must be called once with how the emit ended.
//
// A machine's credits left are decree's latest count less its emits in
// flight; each notification replaces the count. A queued message is
// counted by the notification decree sends once it is in inbox/, which
// may come just before or just after its answer: so between the answer
// and that notification the gate may let one more emit through, which
// decree's -32001 refuses. The gate errs high for that moment, never low:
// it never refuses an emit decree has room for.
func (c *Client) take(machine string) (settle func(outcome), err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.connected {
		return nil, ErrNotConnected
	}
	cr, ok := c.credits[machine]
	switch {
	case !ok:
		return nil, ErrNoCredits
	case cr.bounded && cr.n-int64(c.inflight[machine]) <= 0:
		return nil, ErrNoCredits
	case !cr.bounded && c.inflight[machine] >= c.maxInFlight:
		return nil, ErrNoCredits
	}
	c.inflight[machine]++
	gen := c.gen
	return func(o outcome) {
		c.mu.Lock()
		defer c.mu.Unlock()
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
	}, nil
}

// Emit queues a message through the credit gate: ErrNotConnected or
// ErrNoCredits when the gate refuses it, without waiting; else decree's
// answer, an *RPCError, or ErrTimeout or ErrNotConnected when none came.
func (c *Client) Emit(ctx context.Context, p EmitParams) (EmitResult, error) {
	settle, err := c.take(p.Machine)
	if err != nil {
		return EmitResult{}, err
	}
	var res EmitResult
	err = c.call(ctx, 0, "emit", p, &res)
	switch {
	case err == nil && res.ID == "":
		err = errors.New("decree socket: emit answered no id")
		settle(notQueued)
	case err == nil && !res.Duplicate:
		settle(queued)
	case IsCode(err, CodeQueueFull):
		settle(full)
	default:
		settle(notQueued)
	}
	return res, err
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
