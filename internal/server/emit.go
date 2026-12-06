package server

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"strings"

	"github.com/jtmckay/decree-go/internal/decreesock"
)

// DefaultEmitTimeout bounds each emit or reply on decree's socket: a call
// with no answer by then is a 503 (SPEC.md §4 step 7).
const DefaultEmitTimeout = decreesock.DefaultCallTimeout

// RetryAfter is the Retry-After of every 503 from emit and reply, in
// seconds.
const RetryAfter = "1"

// Messages of the 503s of emit and reply. None repeats decree's text.
const (
	queueFull      = "the machine's queue is full; try again later"
	notConnected   = "decree is not reachable; try again later"
	noAnswer       = "decree did not answer in time; try again later"
	queueFailed    = "could not queue the message; try again later"
	replyFailed    = "could not queue the reply; try again later"
	notUTF8        = "the body must be UTF-8"
	idempotencyBad = "Idempotency-Key must be one value of 1 to 255 printable ASCII characters"
)

// IdempotencyPrefix opens every idempotency_key decree-go sends for an
// HTTP request: http:<endpoint path>:<Idempotency-Key>.
const IdempotencyPrefix = "http:"

// maxIdempotencyKey is the longest idempotency_key decree takes, the
// prefix and endpoint path included.
const maxIdempotencyKey = 255

// emit sends an emit endpoint's message to decree's socket, and responds
// as SPEC.md §4 step 7 says.
func (s *Server) emit(w http.ResponseWriter, r *http.Request, e *endpoint, params map[string]any, body []byte, key string) {
	p := decreesock.EmitParams{Machine: e.machine, Params: params, Body: string(body)}
	if key != "" {
		p.IdempotencyKey = IdempotencyPrefix + e.route + ":" + key
	}
	p.Traceparent, p.Tracestate = traceContext(r.Header)
	ctx, cancel := context.WithTimeout(context.Background(), s.EmitTimeout)
	defer cancel()
	res, err := s.sock().Emit(ctx, p)
	if err != nil {
		s.socketFailed(w, e, "emit", err, http.StatusBadRequest, queueFailed)
		return
	}
	logged(r).messageID = res.ID
	writeJSON(w, http.StatusAccepted, map[string]string{
		"id":      res.ID,
		"machine": e.machine,
	})
}

// sock is the socket client, or one that never connects when the server
// was built without one.
func (s *Server) sock() *decreesock.Client {
	if s.opts.Socket != nil {
		return s.opts.Socket
	}
	return unconnected
}

// unconnected is a client that is never run: every call is
// ErrNotConnected.
var unconnected = decreesock.New("")

// socketFailed answers a refused or failed socket call (SPEC.md §4 step
// 7): decree's -32602 is invalid with decree's message; a full queue, an
// empty credit gate, -32603, no connection and no answer are a 503 with
// Retry-After. Which one is decided by the error's code, never by
// decree's text.
func (s *Server) socketFailed(w http.ResponseWriter, e *endpoint, method string, err error, invalid int, failed string) {
	var re *decreesock.RPCError
	isRPC := errors.As(err, &re)
	attrs := []any{"route", e.route, "method", method, "error", err.Error()}
	if e.machine != "" {
		attrs = append(attrs, "machine", e.machine)
	}
	switch {
	case isRPC && re.Code == decreesock.CodeInvalidParams:
		writeError(w, invalid, re.Text())
		return
	case isRPC && re.Code == decreesock.CodeQueueFull, errors.Is(err, decreesock.ErrNoCredits):
		s.Logger.Warn("queue full", attrs...)
		unavailable(w, queueFull)
	case errors.Is(err, decreesock.ErrNotConnected):
		s.Logger.Error("decree's socket is not connected", attrs...)
		unavailable(w, notConnected)
	case errors.Is(err, decreesock.ErrTimeout):
		s.Logger.Error("decree's socket did not answer in time", attrs...)
		unavailable(w, noAnswer)
	default:
		s.Logger.Error("decree's socket call failed", attrs...)
		unavailable(w, failed)
	}
}

// unavailable is a 503 with Retry-After: decree may take the request
// later.
func unavailable(w http.ResponseWriter, msg string) {
	w.Header().Set("Retry-After", RetryAfter)
	writeError(w, http.StatusServiceUnavailable, msg)
}

// idempotencyKey is the request's Idempotency-Key header: "" when it has
// none, else one value of 1 to 255 printable ASCII characters (space to
// ~) that fits decree's limit with its prefix. ok is false otherwise.
func idempotencyKey(h http.Header, route string) (key string, ok bool) {
	vs := h.Values("Idempotency-Key")
	switch len(vs) {
	case 0:
		return "", true
	case 1:
	default:
		return "", false
	}
	k := vs[0]
	if k == "" || len(k) > maxIdempotencyKey || len(IdempotencyPrefix)+len(route)+1+len(k) > maxIdempotencyKey {
		return "", false
	}
	for i := 0; i < len(k); i++ {
		if k[i] < ' ' || k[i] > '~' {
			return "", false
		}
	}
	return k, true
}

// traceContext is the request's traceparent and tracestate when they are
// valid W3C Trace Context, else "" (SPEC.md §4 step 6).
func traceContext(h http.Header) (parent, state string) {
	tp, ok := traceparent(h)
	if !ok {
		return "", ""
	}
	ts, _ := tracestate(h)
	return tp, ts
}

var (
	traceparentRE = regexp.MustCompile(`^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})(-.*)?$`)
	tracestateKey = regexp.MustCompile(`^(?:[a-z0-9][_0-9a-z\-*/]{0,255}|[a-z0-9][_0-9a-z\-*/]{0,240}@[a-z][_0-9a-z\-*/]{0,13})$`)
	tracestateVal = regexp.MustCompile(`^[\x20-\x2b\x2d-\x3c\x3e-\x7e]{0,255}[\x21-\x2b\x2d-\x3c\x3e-\x7e]$`)
)

// traceparent returns the request's traceparent header when it is one
// valid W3C Trace Context value.
func traceparent(h http.Header) (string, bool) {
	vs := h.Values("Traceparent")
	if len(vs) != 1 {
		return "", false
	}
	v := strings.TrimSpace(vs[0])
	m := traceparentRE.FindStringSubmatch(v)
	if m == nil {
		return "", false
	}
	version, traceID, parentID, extra := m[1], m[2], m[3], m[5]
	switch {
	case version == "ff":
		return "", false
	case version == "00" && extra != "":
		return "", false
	case traceID == strings.Repeat("0", 32), parentID == strings.Repeat("0", 16):
		return "", false
	}
	return v, true
}

// tracestate returns the request's tracestate headers, combined, when they
// are a valid W3C list of at most 32 members.
func tracestate(h http.Header) (string, bool) {
	vs := h.Values("Tracestate")
	if len(vs) == 0 {
		return "", false
	}
	var members []string
	seen := map[string]bool{}
	for _, v := range vs {
		for _, m := range strings.Split(v, ",") {
			m = strings.Trim(m, " \t")
			if m == "" {
				continue
			}
			k, val, ok := strings.Cut(m, "=")
			if !ok || !tracestateKey.MatchString(k) || !tracestateVal.MatchString(val) || seen[k] {
				return "", false
			}
			seen[k] = true
			members = append(members, m)
		}
	}
	if len(members) == 0 || len(members) > 32 {
		return "", false
	}
	return strings.Join(members, ","), true
}
