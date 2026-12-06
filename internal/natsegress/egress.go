// Package natsegress is decree-go's NATS egress (SPEC.md §16): it follows
// the decree daemon's run events on its own connection to the socket
// (`events.subscribe`), and publishes each to JetStream, as a CloudEvent,
// on its own NATS connection. Its cursor lives in a JetStream KV bucket,
// so a restart resumes where the last acknowledged publish left off, and
// JetStream's duplicate window drops what the replay repeats.
package natsegress

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/natsingress"
)

// CursorBucket is the JetStream KV bucket of decree-go's cursors, one
// key per project. decree-go creates it when missing.
const CursorBucket = "DECREE_GO_CURSORS"

// Timings of SPEC.md §16.
const (
	// StoreInterval is the most often the cursor is stored.
	StoreInterval = time.Second
	// StartTimeout bounds the wait at start for NATS, to check the stream
	// and read the cursor.
	StartTimeout = 10 * time.Second
	// publishTimeout bounds the wait for JetStream's ack of one publish.
	publishTimeout = 5 * time.Second
	// storeTimeout bounds one store of the cursor.
	storeTimeout = 5 * time.Second
	// minBackoff and maxBackoff bound the wait before a failed publish
	// is tried again, and before the socket is dialled again.
	minBackoff = 100 * time.Millisecond
	maxBackoff = 5 * time.Second
	// maxLine is the longest line decree sends.
	maxLine = 16 << 20
	// subscribeID is the id of the one request each connection sends.
	subscribeID = 1
)

// Egress publishes a project's run events to JetStream. Use New, then
// Run, then Close.
type Egress struct {
	// Logger receives the egress's connection changes, failed publishes
	// and stores, and truncated replays.
	Logger *slog.Logger

	cfg      config.NATSEgress
	sockPath string
	nc       *nats.Conn
	js       jetstream.JetStream
	kv       jetstream.KeyValue
	// storeInterval is StoreInterval, shorter in tests.
	storeInterval time.Duration

	mu sync.Mutex
	// cursor is the cursor of the latest event JetStream acknowledged (or
	// the first subscribe's result); stored the one last written to KV.
	cursor string
	stored string
}

// New opens the egress's own NATS connection as c's nats: block says,
// waits for it (at most StartTimeout, or until ctx is done), checks that a
// stream covers <subject_prefix>.runs.>, and reads the stored cursor from
// the KV bucket, created when missing. sockPath is decree's socket; the
// egress dials its own connection to it in Run.
func New(ctx context.Context, c *config.Config, sockPath string, logger *slog.Logger) (*Egress, error) {
	if c.NATS == nil || c.NATS.Egress == nil {
		return nil, errors.New("nats.egress is not configured")
	}
	if logger == nil {
		logger = slog.Default()
	}
	logger = logger.With("component", "nats_egress")
	nc, err := natsingress.Connect(c, logger, "-egress")
	if err != nil {
		return nil, fmt.Errorf("nats.egress: %w", err)
	}
	e := &Egress{
		Logger:        logger,
		cfg:           *c.NATS.Egress,
		sockPath:      sockPath,
		nc:            nc,
		storeInterval: StoreInterval,
	}
	if err := e.start(ctx, config.RedactURL(c.NATS.URL)); err != nil {
		nc.Close()
		return nil, err
	}
	return e, nil
}

func (e *Egress) start(ctx context.Context, url string) error {
	ctx, cancel := context.WithTimeout(ctx, StartTimeout)
	defer cancel()
	for !e.nc.IsConnected() {
		select {
		case <-ctx.Done():
			return fmt.Errorf("nats.egress: cannot reach NATS at %s within %s, to check the stream of %s", url, StartTimeout, e.cfg.StreamSubject())
		case <-time.After(50 * time.Millisecond):
		}
	}
	js, err := jetstream.New(e.nc)
	if err != nil {
		return fmt.Errorf("nats.egress: jetstream: %w", err)
	}
	e.js = js
	if err := e.checkStream(ctx); err != nil {
		return err
	}
	kv, err := js.KeyValue(ctx, CursorBucket)
	if errors.Is(err, jetstream.ErrBucketNotFound) {
		kv, err = js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
			Bucket:      CursorBucket,
			Description: "decree-go's event cursors, one key per project",
		})
		if errors.Is(err, jetstream.ErrBucketExists) {
			kv, err = js.KeyValue(ctx, CursorBucket)
		}
	}
	if err != nil {
		return fmt.Errorf("nats.egress: KV bucket %s: %w", CursorBucket, err)
	}
	e.kv = kv
	entry, err := kv.Get(ctx, e.cfg.Project)
	switch {
	case errors.Is(err, jetstream.ErrKeyNotFound):
	case err != nil:
		return fmt.Errorf("nats.egress: read the cursor %s/%s: %w", CursorBucket, e.cfg.Project, err)
	default:
		e.cursor = string(entry.Value())
		e.stored = e.cursor
	}
	return nil
}

// checkStream fails, naming the subject, unless a stream's subjects cover
// every subject the egress publishes to.
func (e *Egress) checkStream(ctx context.Context) error {
	want := e.cfg.StreamSubject()
	streams := e.js.ListStreams(ctx)
	for info := range streams.Info() {
		for _, s := range info.Config.Subjects {
			if Covers(s, want) {
				return nil
			}
		}
	}
	if err := streams.Err(); err != nil {
		return fmt.Errorf("nats.egress: list the JetStream streams to find one covering %s: %w", want, err)
	}
	return fmt.Errorf("nats.egress: no JetStream stream covers %s; create one whose subjects include it", want)
}

// Covers reports whether every subject that subject matches, filter
// matches too: filter is the same or wider.
func Covers(filter, subject string) bool {
	f, s := strings.Split(filter, "."), strings.Split(subject, ".")
	for i, ft := range f {
		if ft == ">" {
			return i < len(s)
		}
		if i >= len(s) {
			return false
		}
		switch st := s[i]; {
		case st == ">":
			return false
		case ft == "*":
		case ft != st || st == "*":
			return false
		}
	}
	return len(f) == len(s)
}

// Cursor is the cursor of the latest event JetStream acknowledged.
func (e *Egress) Cursor() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cursor
}

func (e *Egress) setCursor(c string) {
	e.mu.Lock()
	e.cursor = c
	e.mu.Unlock()
}

// Close closes the egress's NATS connection. Call it after Run returned.
func (e *Egress) Close() {
	e.nc.Close()
}

// Run follows decree's events and publishes them until ctx is done, then
// stores the cursor a last time. It dials the socket again, with backoff,
// whenever the connection drops, and subscribes from the cursor.
func (e *Egress) Run(ctx context.Context) {
	storeDone := make(chan struct{})
	go func() { defer close(storeDone); e.storeLoop(ctx) }()
	defer func() {
		<-storeDone
		sctx, cancel := context.WithTimeout(context.Background(), storeTimeout)
		defer cancel()
		e.store(sctx)
	}()

	backoff := minBackoff
	failing := false
	for ctx.Err() == nil {
		subscribed, overflow, err := e.session(ctx)
		if ctx.Err() != nil {
			return
		}
		if subscribed {
			backoff, failing = minBackoff, false
		}
		if overflow {
			continue // resubscribe at once, from the overflow's cursor
		}
		if !failing {
			failing = true
			e.Logger.Warn("the event stream from decree's socket ended; subscribing again", "socket", e.sockPath, "error", errText(err))
		}
		if !sleep(ctx, backoff) {
			return
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func errText(err error) string {
	if err == nil {
		return "closed by the daemon"
	}
	return err.Error()
}

// sleep waits d, and reports false when ctx was done first.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// storeLoop stores the cursor, when it changed, at most once per
// storeInterval, until ctx is done.
func (e *Egress) storeLoop(ctx context.Context) {
	t := time.NewTicker(e.storeInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			sctx, cancel := context.WithTimeout(ctx, storeTimeout)
			e.store(sctx)
			cancel()
		}
	}
}

// store writes the cursor to the KV bucket when it changed since the last
// store.
func (e *Egress) store(ctx context.Context) {
	e.mu.Lock()
	cur, stored := e.cursor, e.stored
	e.mu.Unlock()
	if cur == stored || cur == "" {
		return
	}
	if _, err := e.kv.Put(ctx, e.cfg.Project, []byte(cur)); err != nil {
		e.Logger.Warn("cannot store the event cursor; trying again", "bucket", CursorBucket, "key", e.cfg.Project, "error", err.Error())
		return
	}
	e.mu.Lock()
	e.stored = cur
	e.mu.Unlock()
}

// incoming is a response or a notification from the socket.
type incoming struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
	Result json.RawMessage `json:"result"`
	Error  *rpcError       `json:"error"`
}

type rpcError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *rpcError) Error() string {
	var s string
	if len(e.Data) > 0 && json.Unmarshal(e.Data, &s) == nil && s != "" {
		return fmt.Sprintf("decree socket: %d %s: %s", e.Code, e.Message, s)
	}
	return fmt.Sprintf("decree socket: %d %s", e.Code, e.Message)
}

// subscribeResult is the result of events.subscribe.
type subscribeResult struct {
	Cursor    string `json:"cursor"`
	Truncated bool   `json:"truncated"`
}

// Notification is an `event` notification's params.
type Notification struct {
	Cursor  string          `json:"cursor"`
	Run     string          `json:"run"`
	Machine string          `json:"machine"`
	Event   json.RawMessage `json:"event"`
}

// session dials the socket, subscribes from the cursor, and publishes
// each event until the connection drops, decree sends events.overflow,
// or ctx is done. subscribed is whether decree answered the subscribe.
func (e *Egress) session(ctx context.Context) (subscribed, overflow bool, err error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", e.sockPath)
	if err != nil {
		return false, false, fmt.Errorf("dial: %w", err)
	}
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
		case <-done:
		}
		conn.Close()
	}()

	params := map[string]any{}
	after := e.Cursor()
	if after != "" {
		params["after"] = after
	}
	if len(e.cfg.Machines) > 0 {
		params["machines"] = e.cfg.Machines
	}
	line, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": subscribeID, "method": "events.subscribe", "params": params})
	if err != nil {
		return false, false, fmt.Errorf("encode events.subscribe: %w", err)
	}
	conn.SetWriteDeadline(time.Now().Add(publishTimeout))
	if _, err := conn.Write(append(line, '\n')); err != nil {
		return false, false, fmt.Errorf("send events.subscribe: %w", err)
	}

	sc := bufio.NewScanner(conn)
	sc.Buffer(make([]byte, 0, 64<<10), maxLine)
	for sc.Scan() {
		b := sc.Bytes()
		if len(b) == 0 || b[0] != '{' {
			continue
		}
		var m incoming
		if err := json.Unmarshal(b, &m); err != nil {
			e.Logger.Warn("unreadable line from decree's socket", "error", err.Error())
			continue
		}
		switch {
		case m.Method == "" && string(m.ID) == fmt.Sprint(subscribeID):
			if m.Error != nil {
				e.Logger.Error("decree's socket refused events.subscribe", "error", m.Error.Error())
				return false, false, m.Error
			}
			var res subscribeResult
			if err := json.Unmarshal(m.Result, &res); err != nil {
				return false, false, fmt.Errorf("decode the result of events.subscribe: %w", err)
			}
			subscribed = true
			e.Logger.Info("following decree's events", "socket", e.sockPath, "after", after, "cursor", res.Cursor)
			if res.Truncated {
				e.Logger.Warn("events may be missing: decree pruned them before they were published", "after", after)
			}
			if e.Cursor() == "" && res.Cursor != "" {
				// Nothing before this position will be streamed.
				e.setCursor(res.Cursor)
			}
		case m.Method == "event":
			var n Notification
			if err := json.Unmarshal(m.Params, &n); err != nil {
				e.Logger.Error("unreadable event notification; skipped", "error", err.Error())
				continue
			}
			if !e.publish(ctx, n) {
				return subscribed, false, ctx.Err()
			}
			if n.Cursor != "" {
				e.setCursor(n.Cursor)
			}
		case m.Method == "events.overflow":
			var p struct {
				Cursor string `json:"cursor"`
			}
			if err := json.Unmarshal(m.Params, &p); err != nil || p.Cursor == "" {
				e.Logger.Warn("unreadable events.overflow; subscribing again from the cursor", "cursor", e.Cursor())
			} else {
				// Every event before it was published: it is the cursor.
				e.setCursor(p.Cursor)
			}
			e.Logger.Warn("fell behind decree's event stream; subscribing again from the cursor", "cursor", e.Cursor())
			return subscribed, true, nil
		}
	}
	return subscribed, false, sc.Err()
}

// publish publishes one event, trying again with backoff until JetStream
// acknowledges it or ctx is done; false when ctx was done first. An event
// that cannot be published (malformed, or too large for the server) is
// logged and skipped: true.
func (e *Egress) publish(ctx context.Context, n Notification) bool {
	msg, err := Message(e.cfg, n)
	if err != nil {
		e.Logger.Error("event not published; skipped", "run", n.Run, "error", err.Error())
		return true
	}
	backoff := minBackoff
	failing := false
	for {
		pctx, cancel := context.WithTimeout(ctx, publishTimeout)
		_, err := e.js.PublishMsg(pctx, msg)
		cancel()
		switch {
		case err == nil:
			if failing {
				e.Logger.Info("publishing events again", "subject", msg.Subject)
			}
			return true
		case ctx.Err() != nil:
			return false
		case errors.Is(err, nats.ErrMaxPayload):
			e.Logger.Error("event too large for the NATS server; skipped", "run", n.Run, "msg_id", msg.Header.Get(jetstream.MsgIDHeader), "error", err.Error())
			return true
		}
		if !failing {
			failing = true
			e.Logger.Warn("cannot publish an event; trying again", "subject", msg.Subject, "error", err.Error())
		}
		if !sleep(ctx, backoff) {
			return false
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

// event is what the egress reads of an event line.
type event struct {
	Seq  *int64 `json:"seq"`
	Type string `json:"type"`
	TS   string `json:"ts"`
}

// Message is the JetStream message of one event notification: its
// subject <prefix>.runs.<machine>.<run, '.' as '_'>.<type>, its
// Nats-Msg-Id and CloudEvents headers, and the event exactly as decree
// wrote it as its data.
func Message(cfg config.NATSEgress, n Notification) (*nats.Msg, error) {
	var ev event
	if err := json.Unmarshal(n.Event, &ev); err != nil {
		return nil, fmt.Errorf("the event is not a JSON object: %w", err)
	}
	switch {
	case ev.Seq == nil:
		return nil, errors.New("the event has no seq")
	case ev.TS == "":
		return nil, errors.New("the event has no ts")
	}
	// A run id never holds '_', so '.' written as '_' is reversible; a
	// machine and an event type hold no '.'.
	for _, f := range []struct{ what, v, bad string }{{"run", n.Run, "_"}, {"machine", n.Machine, "."}, {"type", ev.Type, "."}} {
		if f.v == "" || strings.ContainsAny(f.v, " \t\r\n*>"+f.bad) {
			return nil, fmt.Errorf("the event's %s %q cannot be a subject token", f.what, f.v)
		}
	}
	id := fmt.Sprintf("%s:%d", n.Run, *ev.Seq)
	msg := nats.NewMsg(cfg.Prefix() + ".runs." + n.Machine + "." + strings.ReplaceAll(n.Run, ".", "_") + "." + ev.Type)
	msg.Data = n.Event
	msg.Header.Set(jetstream.MsgIDHeader, id)
	msg.Header.Set("ce-specversion", "1.0")
	msg.Header.Set("ce-id", id)
	msg.Header.Set("ce-source", cfg.Project)
	msg.Header.Set("ce-type", "decree."+ev.Type)
	msg.Header.Set("ce-subject", n.Run)
	msg.Header.Set("ce-time", ev.TS)
	return msg, nil
}
