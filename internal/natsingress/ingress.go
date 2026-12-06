package natsingress

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/decreesock"
	"github.com/jtmckay/decree-go/internal/runstatus"
	"github.com/jtmckay/decree-go/internal/tracectx"
)

// Timings of SPEC.md §15.
const (
	// DefaultCallTimeout bounds each emit or reply on decree's socket.
	DefaultCallTimeout = decreesock.DefaultCallTimeout
	// QueueFullDelay is the NakWithDelay of a message whose machine's
	// credits did not rise within the consumer's AckWait.
	QueueFullDelay = time.Second
	// minBackoff and maxBackoff bound the Nak delay after -32603, no
	// connection or no answer, doubling with each delivery.
	minBackoff = 100 * time.Millisecond
	maxBackoff = 5 * time.Second
	// minIdle and maxIdle bound the wait between fetches that found
	// nothing; it doubles while the stream stays empty.
	minIdle = 50 * time.Millisecond
	maxIdle = time.Second
	// maxBatch is the most messages one fetch asks for.
	maxBatch = 256
	// ackTimeout bounds the wait for the server to confirm an ack.
	ackTimeout = 5 * time.Second
	// setupRetry is the wait before a failed consumer setup is tried
	// again.
	setupRetry = 2 * time.Second
)

// Ingress runs the NATS endpoints of the current config, on one NATS
// connection and decree-go's one socket client.
type Ingress struct {
	// Logger receives what each endpoint does, naming its stream and
	// consumer, never a subject token, header value or body.
	Logger *slog.Logger
	// CallTimeout bounds each emit and reply; DefaultCallTimeout unless
	// set before Apply.
	CallTimeout time.Duration
	// StatusTimeout bounds each `decree status` of a NATS status
	// endpoint; runstatus.DefaultTimeout unless set before Apply.
	StatusTimeout time.Duration

	nc    *nats.Conn
	js    jetstream.JetStream
	sock  *decreesock.Client
	state *connState
	// maxInFlight bounds the replies in flight of one reply endpoint,
	// which take no credit: limits.max_in_flight.
	maxInFlight int

	mu      sync.Mutex
	workers map[string]*worker
	// svc is the NATS service of the status and read endpoints, nil
	// while none is configured.
	svc      *service
	stopped  bool
	stopping sync.WaitGroup

	// dropAck, when set by a test, loses an ack in transit when it
	// returns true, as a broken connection would.
	dropAck func() bool
}

// New connects to NATS as the nats: block of c says. The endpoints start
// with Apply.
func New(c *config.Config, sock *decreesock.Client, logger *slog.Logger) (*Ingress, error) {
	if logger == nil {
		logger = slog.Default()
	}
	st := &connState{}
	nc, err := connect(c, logger, st)
	if err != nil {
		return nil, err
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("jetstream: %w", err)
	}
	return &Ingress{
		Logger:        logger,
		CallTimeout:   DefaultCallTimeout,
		StatusTimeout: runstatus.DefaultTimeout,
		nc:            nc,
		js:            js,
		sock:          sock,
		state:         st,
		maxInFlight:   c.Limits.MaxInFlight,
		workers:       map[string]*worker{},
	}, nil
}

// State reports whether the NATS connection is up, and since when it has
// been in that state (zero before it first connected).
func (in *Ingress) State() (connected bool, since time.Time) {
	in.state.mu.Lock()
	defer in.state.mu.Unlock()
	return in.state.connected && in.nc.IsConnected(), in.state.since
}

// Apply runs the NATS endpoints of c, a validated config: it starts a
// consumer for each added emit or reply endpoint, stops each removed one,
// and gives the others their changed params and patterns. An endpoint
// whose source or action changed is stopped and started again. The status
// and read endpoints are one NATS service, whose endpoints follow too.
func (in *Ingress) Apply(c *config.Config) error {
	next, err := specs(c)
	if err != nil {
		return err
	}
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.stopped {
		return errors.New("the NATS ingress is stopped")
	}
	if c.Limits.MaxInFlight > 0 {
		in.maxInFlight = c.Limits.MaxInFlight
	}
	if err := in.applyService(c); err != nil {
		return err
	}
	for key, w := range in.workers {
		s, ok := next[key]
		if ok && w.spec().sameSource(s) {
			w.cur.Store(s)
			continue
		}
		delete(in.workers, key)
		// Its fetching stops now; its messages in flight finish on their
		// own.
		w.stopFetching()
		in.stopping.Add(1)
		go func() { defer in.stopping.Done(); w.wait(context.Background()) }()
		w.log.Info("NATS endpoint stopped")
	}
	for key, s := range next {
		if _, ok := in.workers[key]; ok {
			continue
		}
		w := in.newWorker(s)
		in.workers[key] = w
		go w.run()
		w.log.Info("NATS endpoint started", "action", s.action, "machine", s.machine)
	}
	return nil
}

// Stop stops fetching on every endpoint, waits until ctx is done for the
// emits and replies already sent to be answered and acked, then closes
// the NATS connection. JetStream redelivers whatever is left unacked.
func (in *Ingress) Stop(ctx context.Context) {
	in.mu.Lock()
	in.stopped = true
	workers := make([]*worker, 0, len(in.workers))
	for _, w := range in.workers {
		workers = append(workers, w)
	}
	in.workers = map[string]*worker{}
	in.stopService()
	in.mu.Unlock()
	for _, w := range workers {
		w.stopFetching()
	}
	for _, w := range workers {
		w.wait(ctx)
	}
	done := make(chan struct{})
	go func() { in.stopping.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
	}
	in.nc.Close()
}

// worker is one NATS endpoint: a fetch loop on its durable consumer, and
// a goroutine per message in flight.
type worker struct {
	in  *Ingress
	cur atomicSpec
	log *slog.Logger

	// ctx is cancelled when the endpoint stops fetching.
	ctx    context.Context
	cancel context.CancelFunc
	// loopDone is closed when the fetch loop has returned.
	loopDone chan struct{}
	inflight sync.WaitGroup

	mu sync.Mutex
	// holdUntil pauses fetching after -32603 or no answer.
	holdUntil time.Time
	// replies is the replies in flight, which take no credit.
	replies int
	// ackWait is the consumer's AckWait.
	ackWait time.Duration
}

func (in *Ingress) newWorker(s *spec) *worker {
	ctx, cancel := context.WithCancel(context.Background())
	w := &worker{
		in:       in,
		log:      in.Logger.With("stream", s.src.Stream, "consumer", s.src.Consumer),
		ctx:      ctx,
		cancel:   cancel,
		loopDone: make(chan struct{}),
	}
	w.cur.Store(s)
	return w
}

func (w *worker) spec() *spec { return w.cur.Load() }

func (w *worker) stopFetching() { w.cancel() }

// wait waits for the fetch loop, then the messages in flight, at most
// until ctx is done.
func (w *worker) wait(ctx context.Context) {
	done := make(chan struct{})
	go func() { <-w.loopDone; w.inflight.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		w.log.Warn("stopped before every message in flight was answered; JetStream redelivers them")
	}
}

// sleep waits d, or until the endpoint stops fetching. It reports whether
// the endpoint still runs.
func (w *worker) sleep(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-w.ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// consumer finds the endpoint's durable pull consumer, creating it when
// missing, and setting its filter subject to the config's when it
// differs. Its other settings are the operator's: MaxAckPending is a
// safety net, not the control; the credit gate is.
func (w *worker) consumer(ctx context.Context) (jetstream.Consumer, error) {
	src := w.spec().src
	st, err := w.in.js.Stream(ctx, src.Stream)
	if err != nil {
		return nil, fmt.Errorf("stream: %w", err)
	}
	cons, err := st.Consumer(ctx, src.Consumer)
	switch {
	case errors.Is(err, jetstream.ErrConsumerNotFound):
		cons, err = st.CreateConsumer(ctx, jetstream.ConsumerConfig{
			Durable:       src.Consumer,
			FilterSubject: src.Subject,
			AckPolicy:     jetstream.AckExplicitPolicy,
		})
		if err != nil {
			return nil, fmt.Errorf("create the durable consumer: %w", err)
		}
		w.log.Info("created the durable pull consumer")
	case err != nil:
		return nil, fmt.Errorf("consumer: %w", err)
	default:
		cfg := cons.CachedInfo().Config
		if cfg.FilterSubject != src.Subject || len(cfg.FilterSubjects) > 0 {
			cfg.FilterSubject, cfg.FilterSubjects = src.Subject, nil
			if cons, err = st.UpdateConsumer(ctx, cfg); err != nil {
				return nil, fmt.Errorf("update the consumer's filter subject: %w", err)
			}
			w.log.Info("updated the durable consumer's filter subject")
		}
	}
	w.mu.Lock()
	w.ackWait = cons.CachedInfo().Config.AckWait
	if w.ackWait <= 0 {
		w.ackWait = 30 * time.Second
	}
	w.mu.Unlock()
	return cons, nil
}

// ready reports whether the endpoint may fetch: NATS and decree's socket
// are up, the credit watch succeeded, and no failure holds it.
func (w *worker) ready() bool {
	if !w.in.nc.IsConnected() || !w.in.sock.Ready() {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return !time.Now().Before(w.holdUntil)
}

// hold pauses fetching for d.
func (w *worker) hold(d time.Duration) {
	w.mu.Lock()
	if t := time.Now().Add(d); t.After(w.holdUntil) {
		w.holdUntil = t
	}
	w.mu.Unlock()
}

// run is the fetch loop. Each fetch asks for no more messages than the
// machine's credit gate holds at that moment: the credits are taken
// before the fetch, and each fetched message emits on one of them.
func (w *worker) run() {
	defer close(w.loopDone)
	var cons jetstream.Consumer
	idle := minIdle
	failing := false
	for w.ctx.Err() == nil {
		if cons == nil {
			ctx, cancel := context.WithTimeout(w.ctx, 10*time.Second)
			c, err := w.consumer(ctx)
			cancel()
			if err != nil {
				if w.ctx.Err() != nil {
					return
				}
				if !failing {
					w.log.Error("cannot use the durable consumer; retrying", "error", err.Error())
				}
				failing = true
				w.sleep(setupRetry)
				continue
			}
			failing = false
			cons = c
		}
		changed := w.in.sock.Changed()
		if !w.ready() {
			w.waitFor(changed, 100*time.Millisecond)
			continue
		}
		s := w.spec()
		var credits []*decreesock.Credit
		n := maxBatch
		if s.action == config.ActionEmit {
			cs, err := w.in.sock.TakeCredits(s.machine, maxBatch)
			if err != nil {
				// No room: fetch nothing until a notification raises
				// the count.
				w.waitFor(changed, time.Second)
				continue
			}
			credits, n = cs, len(cs)
		} else if n = w.replySlots(); n == 0 {
			w.waitFor(changed, 100*time.Millisecond)
			continue
		}
		got := w.fetch(cons, s, credits, n)
		for _, cr := range credits[min(got, len(credits)):] {
			cr.Return()
		}
		if got > 0 {
			idle = minIdle
			continue
		}
		if !w.sleep(idle) {
			return
		}
		idle = min(idle*2, maxIdle)
	}
}

// waitFor waits for changed, at most d, or until the endpoint stops.
func (w *worker) waitFor(changed <-chan struct{}, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-w.ctx.Done():
	case <-changed:
	case <-t.C:
	}
}

// replySlots is how many more replies the endpoint may have in flight.
func (w *worker) replySlots() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return max(min(w.in.maxInFlight-w.replies, maxBatch), 0)
}

// fetch fetches at most n messages that are there now, and starts each.
// It returns how many it started.
func (w *worker) fetch(cons jetstream.Consumer, s *spec, credits []*decreesock.Credit, n int) int {
	batch, err := cons.FetchNoWait(n)
	if err != nil {
		w.log.Warn("fetch failed", "error", err.Error())
		return 0
	}
	got := 0
	for msg := range batch.Messages() {
		if w.ctx.Err() != nil {
			// Stopping: this one is not ours to keep.
			if err := msg.Nak(); err != nil {
				w.log.Warn("nak failed", "error", err.Error())
			}
			continue
		}
		var cr *decreesock.Credit
		if s.action == config.ActionEmit {
			if got >= len(credits) {
				// More than asked for: never happens; leave it to
				// JetStream.
				_ = msg.Nak()
				continue
			}
			cr = credits[got]
		} else {
			w.mu.Lock()
			w.replies++
			w.mu.Unlock()
		}
		got++
		w.inflight.Add(1)
		go w.handle(msg, s, cr)
	}
	if err := batch.Error(); err != nil && !errors.Is(err, jetstream.ErrNoMessages) && w.ctx.Err() == nil {
		w.log.Warn("fetch ended with an error", "error", err.Error())
	}
	return got
}

// handle is one message, from its fetch until it is acked, nakked or
// termed.
func (w *worker) handle(msg jetstream.Msg, s *spec, cr *decreesock.Credit) {
	defer w.inflight.Done()
	md, err := msg.Metadata()
	if err != nil {
		if cr != nil {
			cr.Return()
		}
		w.log.Error("a message without JetStream metadata; termed", "error", err.Error())
		w.term(msg)
		return
	}
	if s.action == config.ActionReply {
		defer func() {
			w.mu.Lock()
			w.replies--
			w.mu.Unlock()
		}()
		w.reply(msg, md, s)
		return
	}
	w.emit(msg, md, s, cr)
}

// traceContext is the message's traceparent and tracestate headers when
// they are valid W3C Trace Context.
func traceContext(h nats.Header) (parent, state string) {
	hh := http.Header{}
	for k, vs := range h {
		for _, v := range vs {
			hh.Add(k, v)
		}
	}
	return tracectx.FromHeader(hh)
}

// emit sends one message's emit on its credit, and settles the message by
// decree's answer (SPEC.md §15, Errors).
func (w *worker) emit(msg jetstream.Msg, md *jetstream.MsgMetadata, s *spec, cr *decreesock.Credit) {
	params, why := s.paramsFor(msg.Subject())
	if why == "" && !utf8.Valid(msg.Data()) {
		why = "the body must be UTF-8"
	}
	if why != "" {
		cr.Return()
		w.refused(msg, md, s, why)
		return
	}
	p := decreesock.EmitParams{
		Machine:        s.machine,
		Params:         params,
		Body:           string(msg.Data()),
		IdempotencyKey: IdempotencyKey(s.src.Stream, msg.Headers().Get(MsgIDHeader), md.Sequence.Stream),
	}
	p.Traceparent, p.Tracestate = traceContext(msg.Headers())
	for {
		ctx, cancel := context.WithTimeout(context.Background(), w.in.CallTimeout)
		res, err := cr.Emit(ctx, p)
		cancel()
		var re *decreesock.RPCError
		switch {
		case err == nil:
			w.ack(msg, res.ID, res.Duplicate)
			return
		case decreesock.IsCode(err, decreesock.CodeQueueFull):
			if cr = w.waitForCredit(msg, s.machine); cr == nil {
				return
			}
		case errors.As(err, &re) && re.Code == decreesock.CodeInvalidParams:
			w.refused(msg, md, s, re.Text())
			return
		default:
			w.retryLater(msg, md, err)
			return
		}
	}
}

// waitForCredit holds a message decree refused with -32001: not acked,
// with InProgress sent while it waits for the machine's credits to rise.
// It returns a credit once they rose, or nil after NakWithDelay when they
// did not within the consumer's AckWait, or the endpoint stopped.
func (w *worker) waitForCredit(msg jetstream.Msg, machine string) *decreesock.Credit {
	w.mu.Lock()
	ackWait := w.ackWait
	w.mu.Unlock()
	deadline := time.NewTimer(ackWait)
	defer deadline.Stop()
	tick := time.NewTicker(max(ackWait/3, 10*time.Millisecond))
	defer tick.Stop()
	w.inProgress(msg)
	for {
		changed := w.in.sock.Changed()
		if cs, err := w.in.sock.TakeCredits(machine, 1); err == nil {
			return cs[0]
		}
		select {
		case <-changed:
		case <-tick.C:
			w.inProgress(msg)
		case <-deadline.C:
			w.log.Info("the machine's queue stayed full for the consumer's AckWait; nakked with a delay", "machine", machine)
			w.nak(msg, QueueFullDelay)
			return nil
		case <-w.ctx.Done():
			w.nak(msg, 0)
			return nil
		}
	}
}

// replyPayload is a NATS reply's payload. Any other shape is a -32602.
type replyPayload struct {
	To    *string `json:"to"`
	Event *string `json:"event"`
	Note  *string `json:"note"`
}

// parseReply reads a reply payload: { "to", "event", "note"? }, to and
// event non-empty strings, note a string, and nothing else.
func parseReply(data []byte) (decreesock.ReplyParams, string) {
	const shape = `a reply's payload must be {"to": "<wait id>", "event": "<event>", "note": "…"}`
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var p replyPayload
	if err := dec.Decode(&p); err != nil {
		return decreesock.ReplyParams{}, shape
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return decreesock.ReplyParams{}, shape
	}
	if p.To == nil || *p.To == "" || p.Event == nil || *p.Event == "" {
		return decreesock.ReplyParams{}, shape
	}
	return decreesock.ReplyParams{To: *p.To, Event: *p.Event, Note: p.Note}, ""
}

// reply sends one message's reply, and settles the message by decree's
// answer. A reply takes no credit and no idempotency key.
func (w *worker) reply(msg jetstream.Msg, md *jetstream.MsgMetadata, s *spec) {
	p, why := parseReply(msg.Data())
	if why != "" {
		w.refused(msg, md, s, why)
		return
	}
	p.Traceparent, p.Tracestate = traceContext(msg.Headers())
	ctx, cancel := context.WithTimeout(context.Background(), w.in.CallTimeout)
	res, err := w.in.sock.Reply(ctx, p)
	cancel()
	var re *decreesock.RPCError
	switch {
	case err == nil:
		w.ack(msg, res.ID, false)
	case errors.As(err, &re) && re.Code == decreesock.CodeInvalidParams:
		w.refused(msg, md, s, re.Text())
	default:
		w.retryLater(msg, md, err)
	}
}

// ack acks a message decree owns: it answered an id.
func (w *worker) ack(msg jetstream.Msg, id string, duplicate bool) {
	ctx, cancel := context.WithTimeout(context.Background(), ackTimeout)
	defer cancel()
	err := errors.New("lost in transit")
	if w.in.dropAck == nil || !w.in.dropAck() {
		err = msg.DoubleAck(ctx)
	}
	if err != nil {
		// JetStream redelivers it; its idempotency key queues it once.
		w.log.Warn("ack failed; the redelivery is answered as a duplicate", "message_id", id, "error", err.Error())
		return
	}
	attrs := []any{"message_id", id}
	if duplicate {
		attrs = append(attrs, "duplicate", true)
	}
	w.log.Info("queued", attrs...)
}

// refused settles a message decree refused (-32602), or that is refused
// as decree would: published to dead_letter, with its headers, when one
// is set, then termed. A redelivered reply is termed and logged at info:
// its first delivery most likely landed.
func (w *worker) refused(msg jetstream.Msg, md *jetstream.MsgMetadata, s *spec, why string) {
	if s.action == config.ActionReply && md.NumDelivered > 1 {
		w.log.Info("a redelivered reply was refused; its first delivery most likely landed; termed", "error", why)
		w.term(msg)
		return
	}
	w.log.Error("decree refused the message", "error", why)
	if dl := s.src.DeadLetter; dl != "" {
		out := &nats.Msg{Subject: dl, Data: msg.Data(), Header: nats.Header{}}
		for k, vs := range msg.Headers() {
			out.Header[k] = append([]string(nil), vs...)
		}
		err := w.in.nc.PublishMsg(out)
		if err == nil {
			err = w.in.nc.FlushTimeout(ackTimeout)
		}
		if err != nil {
			w.log.Error("cannot publish to the dead-letter subject; nakked", "error", err.Error())
			w.nak(msg, backoff(md.NumDelivered))
			return
		}
		w.log.Info("published to the dead-letter subject")
	}
	w.term(msg)
}

// retryLater naks a message whose call failed with -32603, no connection
// or no answer, with a backoff by its deliveries, and pauses fetching for
// as long. Nothing is fetched while the socket is down.
func (w *worker) retryLater(msg jetstream.Msg, md *jetstream.MsgMetadata, err error) {
	d := backoff(md.NumDelivered)
	w.log.Warn("decree did not take the message; nakked with backoff", "error", err.Error(), "delay_ms", d.Milliseconds())
	w.hold(d)
	w.nak(msg, d)
}

// backoff is the Nak delay of a message delivered n times: 100 ms,
// doubling to 5 s.
func backoff(n uint64) time.Duration {
	d := minBackoff
	for i := uint64(1); i < n && d < maxBackoff; i++ {
		d *= 2
	}
	return min(d, maxBackoff)
}

func (w *worker) nak(msg jetstream.Msg, d time.Duration) {
	var err error
	if d > 0 {
		err = msg.NakWithDelay(d)
	} else {
		err = msg.Nak()
	}
	if err != nil {
		w.log.Warn("nak failed", "error", err.Error())
	}
}

func (w *worker) term(msg jetstream.Msg) {
	if err := msg.Term(); err != nil {
		w.log.Warn("term failed", "error", err.Error())
	}
}

func (w *worker) inProgress(msg jetstream.Msg) {
	if err := msg.InProgress(); err != nil {
		w.log.Warn("in-progress failed", "error", err.Error())
	}
}
