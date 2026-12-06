package server

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jtmckay/decree-go/internal/decreetest"
)

// replyConfig has an emit endpoint and reply endpoints: /approve/{wait_id}
// on its own secret, as the example's, and /reply/{w}/{e}, whose event
// comes from the path, on the default one.
const replyConfig = `endpoints:
  - path: /notify
    message: { machine: notify }
  - path: /approve/{wait_id}
    action: reply
    secret_env: DECREE_GO_APPROVE_SECRET
    patterns: { wait_id: '[A-Za-z0-9._-]{1,128}' }
    body: optional
    reply:
      to: '{{wait_id}}'
      event: approve
  - path: /reply/{w}/{e}
    action: reply
    patterns: { e: '[a-z]+' }
    reply: { to: '{{w}}', event: '{{e}}' }
  - path: /strict/{w}
    action: reply
    body: required
    reply: { to: '{{w}}', event: approve }
`

// TestReplyParams: a reply endpoint sends decree's socket reply { to,
// event, note }, the note the body unchanged, and no note for an empty
// body.
func TestReplyParams(t *testing.T) {
	const waitID = "20261005T043125Z-0a1b2c.w3"
	cases := []struct {
		name string
		req  req
		want string
	}{
		{"no note", req{path: "/approve/" + waitID}, `{"to":"` + waitID + `","event":"approve"}`},
		{"note", req{path: "/approve/" + waitID, body: "looks good"}, `{"to":"` + waitID + `","event":"approve","note":"looks good"}`},
		{"starts with -", req{path: "/approve/w", body: "-x note"}, `{"to":"w","event":"approve","note":"-x note"}`},
		{"no newline added", req{path: "/approve/w", body: "two\nlines"}, `{"to":"w","event":"approve","note":"two\nlines"}`},
		{"trailing newline kept", req{path: "/approve/w", body: "line\n"}, `{"to":"w","event":"approve","note":"line\n"}`},
		{"whitespace is a note", req{path: "/approve/w", body: " "}, `{"to":"w","event":"approve","note":" "}`},
		{"NUL", req{path: "/approve/w", body: "a\x00b"}, `{"to":"w","event":"approve","note":"a\u0000b"}`},
		{"event from the path", req{path: "/reply/r.w1/reject", bearer: secret}, `{"to":"r.w1","event":"reject"}`},
		{"trailing slash", req{path: "/approve/w/"}, `{"to":"w","event":"approve"}`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t, replyConfig)
			if c.req.bearer == "" {
				c.req.bearer = approveSecret
			}
			accepted(t, f.do(t, c.req))
			reqs := f.sock.Requests("reply")
			if len(reqs) != 1 {
				t.Fatalf("%d replies, want 1", len(reqs))
			}
			if got := string(reqs[0].Params); got != c.want {
				t.Errorf("params %s, want %s", got, c.want)
			}
			if n := len(f.emits(t)); n != 0 {
				t.Errorf("%d emits, want none", n)
			}
			if calls := f.stub.Calls(t); len(calls) != 2 {
				t.Errorf("decree calls %q, want only validation's", calls)
			}
		})
	}
}

// TestReplyAccepted: a 202 carries decree's id, and the to and event
// replied.
func TestReplyAccepted(t *testing.T) {
	f := newFixture(t, replyConfig)
	rec := f.do(t, req{path: "/approve/r.w3", bearer: approveSecret, body: "ok"})
	got := accepted(t, rec)
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	var answer struct{ ID string }
	json.Unmarshal(f.sock.Requests("reply")[0].Answer, &answer)
	want := map[string]string{"id": answer.ID, "to": "r.w3", "event": "approve"}
	if len(got) != len(want) || answer.ID == "" {
		t.Errorf("body %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %q, want %q", k, got[k], v)
		}
	}
}

// TestReplyTwice is the acceptance criterion: a reply is 202, and a second
// reply to the same wait is 409 with decree's message.
func TestReplyTwice(t *testing.T) {
	f := newFixture(t, replyConfig)
	accepted(t, f.do(t, req{path: "/approve/r.w3", bearer: approveSecret}))
	rec := f.do(t, req{path: "/approve/r.w3", bearer: approveSecret})
	if rec.Code != http.StatusConflict {
		t.Fatalf("status %d, want 409", rec.Code)
	}
	if msg := errorBody(t, rec); msg != "the wait `r.w3` already has a reply" {
		t.Errorf("error %q, want decree's message", msg)
	}
}

func TestReplyStatuses(t *testing.T) {
	cfg := "limits: { max_body_bytes: 16 }\n" + replyConfig
	long := strings.Repeat("a", 129)
	cases := []struct {
		name   string
		setup  func(t *testing.T, f *fixture)
		req    req
		status int
		msg    string
		allow  string
		runs   bool
	}{
		{name: "queued", req: req{path: "/approve/r.w3", bearer: approveSecret, body: "x"}, status: 202, runs: true},
		{name: "note at the cap", req: req{path: "/approve/r", bearer: approveSecret, body: strings.Repeat("x", 16)}, status: 202, runs: true},
		{name: "wait id at its limit", req: req{path: "/approve/" + long[1:], bearer: approveSecret}, status: 202, runs: true},
		{name: "not waiting", setup: func(t *testing.T, f *fixture) {
			f.sock.Fail("reply", &decreetest.RPCError{Code: -32602, Message: "Invalid params", Data: "run r is not waiting"})
		}, req: req{path: "/approve/r", bearer: approveSecret}, status: 409, msg: "run r is not waiting", runs: true},
		{name: "invalid params without data", setup: func(t *testing.T, f *fixture) {
			f.sock.Fail("reply", &decreetest.RPCError{Code: -32602, Message: "Invalid params"})
		}, req: req{path: "/approve/r", bearer: approveSecret}, status: 409, msg: "Invalid params", runs: true},
		{name: "internal", setup: func(t *testing.T, f *fixture) {
			f.sock.Fail("reply", &decreetest.RPCError{Code: -32603, Message: "Internal error", Data: "secret detail"})
		}, req: req{path: "/approve/r", bearer: approveSecret}, status: 503, msg: replyFailed, runs: true},
		{name: "queue full", setup: func(t *testing.T, f *fixture) {
			f.sock.Fail("reply", &decreetest.RPCError{Code: -32001, Message: "Queue full", Data: map[string]any{"machine": "m", "queue": 1}})
		}, req: req{path: "/approve/r", bearer: approveSecret}, status: 503, msg: queueFull, runs: true},
		{name: "no answer in time", setup: func(t *testing.T, f *fixture) {
			f.sock.SetDelay("reply", 500*time.Millisecond)
			f.srv.EmitTimeout = 100 * time.Millisecond
		}, req: req{path: "/approve/r", bearer: approveSecret}, status: 503, msg: noAnswer, runs: true},
		{name: "not connected", setup: func(t *testing.T, f *fixture) {
			f.sock.Close()
			waitFor(t, "disconnected", func() bool { ok, _ := f.client.State(); return !ok })
		}, req: req{path: "/approve/r", bearer: approveSecret}, status: 503, msg: notConnected},
		{name: "note too large", req: req{path: "/approve/r", bearer: approveSecret, body: strings.Repeat("x", 17)}, status: 413, msg: "the body is larger than 16 bytes"},
		{name: "note not UTF-8", req: req{path: "/approve/r", bearer: approveSecret, body: "a\xffb"}, status: 400, msg: notUTF8},
		{name: "wait_id too long", req: req{path: "/approve/" + long, bearer: approveSecret}, status: 400, msg: "parameter wait_id does not match its pattern"},
		{name: "wait_id outside its pattern", req: req{path: "/approve/a%20b", bearer: approveSecret}, status: 400, msg: "parameter wait_id does not match its pattern"},
		{name: "default wait-id pattern", req: req{path: "/strict/a%21b", bearer: secret, body: "x"}, status: 400, msg: "parameter w does not match its pattern"},
		{name: "event outside its pattern", req: req{path: "/reply/r/Approve", bearer: secret}, status: 400, msg: "parameter e does not match its pattern"},
		{name: "body required", req: req{path: "/strict/r.w1", bearer: secret, body: " "}, status: 400, msg: "a body is required"},
		{name: "body required, given", req: req{path: "/strict/r.w1", bearer: secret, body: "why"}, status: 202, runs: true},
		{name: "no bearer", req: req{path: "/approve/r"}, status: 401, msg: "unauthorized"},
		{name: "GET", req: req{method: "GET", path: "/approve/r", bearer: approveSecret}, status: 405, msg: "method not allowed", allow: "POST"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t, cfg)
			if c.setup != nil {
				c.setup(t, f)
			}
			rec := f.do(t, c.req)
			if rec.Code != c.status {
				t.Fatalf("status %d, body %s; want %d", rec.Code, rec.Body, c.status)
			}
			if c.msg != "" {
				if msg := errorBody(t, rec); msg != c.msg {
					t.Errorf("error %q, want %q", msg, c.msg)
				}
			}
			if got := rec.Header().Get("Allow"); got != c.allow {
				t.Errorf("Allow = %q, want %q", got, c.allow)
			}
			if c.status == 503 && rec.Header().Get("Retry-After") != "1" {
				t.Errorf("Retry-After %q, want 1", rec.Header().Get("Retry-After"))
			}
			if n := len(f.sock.Requests("reply")); (n > 0) != c.runs {
				t.Errorf("decree got %d replies", n)
			}
		})
	}
}

// TestReplyOwnSecret: a reply endpoint with its own secret takes that
// secret only: the top-level one gets 401, and its own opens no other
// endpoint.
func TestReplyOwnSecret(t *testing.T) {
	f := newFixture(t, replyConfig)
	for _, c := range []struct {
		r    req
		want int
	}{
		{req{path: "/approve/r.w1", bearer: approveSecret, body: "ok"}, http.StatusAccepted},
		{req{path: "/approve/r.w1", bearer: secret, body: "ok"}, http.StatusUnauthorized},
		{req{path: "/notify", bearer: approveSecret, body: "x"}, http.StatusUnauthorized},
		{req{path: "/reply/r.w1/approve", bearer: approveSecret}, http.StatusUnauthorized},
		{req{path: "/reply/r.w2/approve", bearer: secret}, http.StatusAccepted},
	} {
		rec := f.do(t, c.r)
		if rec.Code != c.want {
			t.Errorf("POST %s with %.4s…: %d, want %d", c.r.path, c.r.bearer, rec.Code, c.want)
		}
		if c.want == http.StatusUnauthorized && rec.Header().Get("WWW-Authenticate") != "Bearer" {
			t.Errorf("POST %s: no WWW-Authenticate", c.r.path)
		}
	}
	if n := len(f.sock.Requests("reply")); n != 2 {
		t.Errorf("%d replies, want 2", n)
	}
}

// TestReplyTraceContext: a reply carries the request's valid trace
// context, and nothing of an invalid one.
func TestReplyTraceContext(t *testing.T) {
	const tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	f := newFixture(t, replyConfig)
	for i, h := range []http.Header{{"Traceparent": {tp}, "Tracestate": {"a=1"}}, {"Traceparent": {"garbage"}}} {
		accepted(t, f.do(t, req{path: "/approve/r" + strconv.Itoa(i), bearer: approveSecret, header: h}))
	}
	replies := f.replies(t)
	if len(replies) != 2 {
		t.Fatalf("%d replies, want 2", len(replies))
	}
	if r := replies[0]; r.Traceparent != tp || r.Tracestate != "a=1" {
		t.Errorf("valid: traceparent %q, tracestate %q", r.Traceparent, r.Tracestate)
	}
	if r := replies[1]; r.Traceparent != "" || r.Tracestate != "" {
		t.Errorf("invalid: traceparent %q passed", r.Traceparent)
	}
}

// TestReplyLogged: one request record with the route pattern and the
// reply's id, never the wait id, the event or the note.
func TestReplyLogged(t *testing.T) {
	f := newFixture(t, replyConfig)
	logs := captureLogs(f.srv)
	f.do(t, req{path: "/reply/secret-wait-id/secretevent", bearer: secret, body: "secret note"})
	f.sock.Fail("reply", &decreetest.RPCError{Code: -32603, Message: "Internal error", Data: "disk"})
	f.do(t, req{path: "/reply/secret-wait-id/secretevent", bearer: secret, body: "secret note"})
	recs := requestRecords(t, logs)
	if len(recs) != 2 {
		t.Fatalf("%d request records, want 2:\n%s", len(recs), logs)
	}
	var answer struct{ ID string }
	json.Unmarshal(f.sock.Requests("reply")[0].Answer, &answer)
	if m := recs[0]; m["method"] != "POST" || m["route"] != "/reply/{w}/{e}" || m["status"] != 202.0 || m["message_id"] != answer.ID {
		t.Errorf("record %v", m)
	}
	if m := recs[1]; m["status"] != 503.0 {
		t.Errorf("record %v", m)
	}
	if !strings.Contains(logs.String(), "decree's socket call failed") {
		t.Errorf("the failure is not logged:\n%s", logs)
	}
	if strings.Contains(logs.String(), "secret") {
		t.Errorf("the logs hold a parameter or the note:\n%s", logs)
	}
}

// TestReplyBudgets: a reply endpoint spends from the same budgets as an
// emit endpoint (SPEC.md §6).
func TestReplyBudgets(t *testing.T) {
	f := newFixture(t, limitsConfig(t, 2, 2))
	f.clock()
	ok := req{path: "/approve/r.w1", bearer: approveSecret, body: "note"}
	// Failed authentication spends the failure budget...
	bad := ok
	bad.bearer = wrongBearer
	for i, want := range []int{401, 401, 429} {
		if rec := f.do(t, bad); rec.Code != want {
			t.Fatalf("bad bearer %d: status %d, want %d", i+1, rec.Code, want)
		}
	}
	// ...which does not lock out a caller with the secret, who spends
	// rate_max together with the emit endpoints.
	if rec := f.do(t, ok); rec.Code != http.StatusAccepted {
		t.Fatalf("status %d, body %s; want 202", rec.Code, rec.Body)
	}
	if rec := f.do(t, req{path: "/notify/backup", bearer: secret, body: "x"}); rec.Code != http.StatusAccepted {
		t.Fatalf("emit endpoint: status %d, want 202", rec.Code)
	}
	rec := f.do(t, ok)
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("rate_max spent: status %d, Retry-After %q; want 429 with Retry-After", rec.Code, rec.Header().Get("Retry-After"))
	}
}

// TestReply400SpendsRequestBudget: a parameter outside its pattern from an
// authenticated caller spends rate_max, not the failure budget.
func TestReply400SpendsRequestBudget(t *testing.T) {
	f := newFixture(t, limitsConfig(t, 60, 1))
	f.clock()
	for i := 0; i < 3; i++ {
		if rec := f.do(t, req{path: "/approve/a%20b", bearer: approveSecret}); rec.Code != http.StatusBadRequest {
			t.Fatalf("status %d, want 400", rec.Code)
		}
	}
	if rec := f.do(t, req{path: "/approve/r", bearer: wrongBearer}); rec.Code != http.StatusUnauthorized {
		t.Fatalf("status %d, want 401: the failure budget is unspent", rec.Code)
	}
}

// TestWildcardsBesideReserved: configured paths of parameters only, which
// overlap /healthz and /openapi.json as net/http patterns, are served
// beside them, and a wrong method on either is a 405.
func TestWildcardsBesideReserved(t *testing.T) {
	cfg := `project: .
endpoints:
  - path: /{a}
    body: optional
    message: { machine: notify, params: { title: '{{a}}' } }
  - path: /{a}/x
    body: optional
    message: { machine: notify, params: { title: '{{a}}' } }
  - path: /{a}/{b}
    action: reply
    reply: { to: '{{a}}', event: '{{b}}' }
`
	f := newFixture(t, cfg)
	cases := []struct {
		req    req
		status int
		allow  string
	}{
		{req{path: "/hello", bearer: secret}, 202, ""},
		{req{path: "/runs/x", bearer: secret}, 202, ""},
		{req{path: "/r.w1/approve", bearer: secret}, 202, ""},
		{req{method: "GET", path: "/openapi.json"}, 200, ""},
		{req{method: "GET", path: "/hello", bearer: secret}, 405, "POST"},
		{req{method: "GET", path: "/hello/x", bearer: secret}, 405, "POST"},
		{req{method: "PUT", path: "/openapi.json", bearer: secret}, 405, "GET, HEAD, POST"},
		{req{method: "DELETE", path: "/r/approve", bearer: secret}, 405, "POST"},
	}
	for _, c := range cases {
		rec := f.do(t, c.req)
		if rec.Code != c.status {
			t.Errorf("%s %s: status %d, body %s; want %d", c.req.method, c.req.path, rec.Code, rec.Body, c.status)
		}
		if got := rec.Header().Get("Allow"); got != c.allow {
			t.Errorf("%s %s: Allow %q, want %q", c.req.method, c.req.path, got, c.allow)
		}
	}
	// Off, /openapi.json is one more path of /{a}.
	g := newFixtureWith(t, cfg, Options{})
	if rec := g.do(t, req{method: "GET", path: "/openapi.json"}); rec.Code != 405 || rec.Header().Get("Allow") != "POST" {
		t.Errorf("GET /openapi.json, off: %d, Allow %q; want 405, POST", rec.Code, rec.Header().Get("Allow"))
	}
}
