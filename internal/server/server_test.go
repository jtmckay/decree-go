package server

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/decreesock"
	"github.com/jtmckay/decree-go/internal/decreetest"
)

var update = flag.Bool("update", false, "rewrite the golden files")

func TestMain(m *testing.M) {
	// As main does: decree inherits the service's umask.
	SetUmask()
	os.Exit(m.Run())
}

var (
	secret      = strings.Repeat("a", 64)
	comfySecret = strings.Repeat("b", 32)
	// approveSecret is the own secret of the example's reply endpoint.
	approveSecret = strings.Repeat("d", 48)
	// readSecret is the own secret of the example's read endpoint.
	readSecret = strings.Repeat("r", 40)
	// mcpSecret is the MCP endpoint's secret.
	mcpSecret = strings.Repeat("m", 40)
)

const (
	notifyMachine = `name: notify
description: test machine
initial: send
data:
  title:    { type: string, default: Untitled }
  priority: { type: string, default: low }
states:
  send: { invoke: send, transitions: { done: done } }
  done: { final: true }
`
	comfyMachine = `name: comfy_image
description: test machine
initial: render
data:
  workflow:      { type: string, default: txt2img }
  output_prefix: { type: string, default: comfy/out }
states:
  render: { invoke: render, transitions: { done: done } }
  done: { final: true }
`
	flagMachine = `name: flags
description: test machine
initial: go
data:
  note:  { type: string, default: x }
  count: { type: int, default: 1 }
  loud:  { type: bool, default: false }
states:
  go: { invoke: go, transitions: { done: done } }
  done: { final: true }
`
	reviewMachine = `name: review
description: test machine
initial: approval
states:
  approval: { reply: { options: [approve, reject] }, transitions: { approve: done, reject: done } }
  done: { final: true }
`
	leaseMachine = `name: gpu_lease
description: test machine
initial: hold
states:
  hold: { invoke: hold, transitions: { done: done } }
  done: { final: true }
`
)

// fixture is a temp project served by a Server, with a stub decree and a
// stub of its daemon's socket, to which the Server's client is connected.
type fixture struct {
	srv  *Server
	stub *decreetest.Stub
	sock *decreetest.Socket
	// client is the Server's socket client.
	client *decreesock.Client
	proj   string
	// path is the config file, and cfg the config loaded from it.
	path string
	cfg  *config.Config
}

func write(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func exampleConfig(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile("../../example/.decree/decree-go.yml")
	if err != nil {
		t.Fatal(err)
	}
	// The tests supervise a stub daemon; the example leaves it to its own container.
	return strings.Replace(string(raw), "enabled: false ", "enabled: true ", 1)
}

// newFixture validates cfg in a temp project holding the test machines,
// as decree-go does at startup, and builds its Server, with GET
// /openapi.json on.
func newFixture(t *testing.T, cfg string) *fixture {
	t.Helper()
	return newFixtureWith(t, cfg, Options{OpenAPI: true})
}

// newFixtureWith is newFixture with the Server built with opts.
func newFixtureWith(t *testing.T, cfg string, opts Options) *fixture {
	t.Helper()
	return newFixtureHook(t, cfg, opts, nil)
}

// newFixtureHook is newFixtureWith with hook run on the stub socket before
// the client connects. With a hook, it does not wait for the credits.
func newFixtureHook(t *testing.T, cfg string, opts Options, hook func(*decreetest.Socket)) *fixture {
	t.Helper()
	proj := t.TempDir()
	write(t, config.MachineFile(proj, "notify"), notifyMachine)
	write(t, config.MachineFile(proj, "comfy_image"), comfyMachine)
	write(t, config.MachineFile(proj, "flags"), flagMachine)
	write(t, config.MachineFile(proj, "gpu_lease"), leaseMachine)
	write(t, config.MachineFile(proj, "review"), reviewMachine)
	path := filepath.Join(proj, "decree-go.yml")
	write(t, path, cfg)
	stub := decreetest.New(t)
	stub.OnPath(t)
	t.Setenv(config.ListenEnv, "")
	t.Setenv("DECREE_GO_SECRET", secret)
	t.Setenv("COMFY_SECRET", comfySecret)
	t.Setenv("DECREE_GO_APPROVE_SECRET", approveSecret)
	t.Setenv("DECREE_GO_READ_SECRET", readSecret)
	t.Setenv(config.DefaultMCPSecretEnv, mcpSecret)
	c, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if errs := config.Validate(c, config.Options{}); errs != nil {
		t.Fatalf("config invalid:\n%v", errs)
	}
	sock := decreetest.ServeSocket(t, c.ProjectDir)
	if hook != nil {
		hook(sock)
	}
	if opts.Socket == nil {
		opts.Socket = startClient(t, sock.Path)
	}
	srv, err := New(c, opts)
	if err != nil {
		t.Fatal(err)
	}
	srv.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	f := &fixture{srv: srv, stub: stub, sock: sock, client: opts.Socket, proj: c.ProjectDir, path: path, cfg: c}
	// Every machine an emit endpoint names, HTTP or NATS: the client
	// watches them all, and a NATS-only config has no HTTP emit endpoint
	// to wait on.
	for _, m := range c.EmitMachines() {
		if hook != nil {
			break
		}
		waitFor(t, "the credits of "+m, func() bool { _, _, ok := f.client.Available(m); return ok })
	}
	return f
}

// startClient runs a socket client of path until the test ends.
func startClient(t *testing.T, path string) *decreesock.Client {
	t.Helper()
	cl := decreesock.New(path)
	cl.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); cl.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	return cl
}

// sockEmit is one emit the socket received.
type sockEmit struct {
	Machine        string          `json:"machine"`
	Params         map[string]any  `json:"params"`
	Body           string          `json:"body"`
	IdempotencyKey string          `json:"idempotency_key"`
	Traceparent    string          `json:"traceparent"`
	Tracestate     string          `json:"tracestate"`
	Raw            json.RawMessage `json:"-"`
}

// emits returns the emits decree's socket received, in order.
func (f *fixture) emits(t *testing.T) []sockEmit {
	t.Helper()
	var out []sockEmit
	for _, r := range f.sock.Requests("emit") {
		var e sockEmit
		r.Decode(t, &e)
		e.Raw = r.Params
		out = append(out, e)
	}
	return out
}

// replies returns the replies decree's socket received, in order.
func (f *fixture) replies(t *testing.T) []decreesock.ReplyParams {
	t.Helper()
	var out []decreesock.ReplyParams
	for _, r := range f.sock.Requests("reply") {
		var p decreesock.ReplyParams
		r.Decode(t, &p)
		out = append(out, p)
	}
	return out
}

type req struct {
	method, path, bearer, body string
	header                     http.Header
}

func (f *fixture) do(t *testing.T, r req) *httptest.ResponseRecorder {
	t.Helper()
	if r.method == "" {
		r.method = http.MethodPost
	}
	hr := httptest.NewRequest(r.method, "http://decree-go.test"+r.path, strings.NewReader(r.body))
	for k, vs := range r.header {
		for _, v := range vs {
			hr.Header.Add(k, v)
		}
	}
	if r.bearer != "" {
		hr.Header.Set("Authorization", "Bearer "+r.bearer)
	}
	rec := httptest.NewRecorder()
	f.srv.ServeHTTP(rec, hr)
	return rec
}

// errorBody checks that rec is a JSON error response and returns its message.
func errorBody(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("body %q is not JSON: %v", rec.Body, err)
	}
	msg, ok := body["error"].(string)
	if !ok || len(body) != 1 {
		t.Fatalf("body %q is not {\"error\": …}", rec.Body)
	}
	return msg
}

// accepted checks that rec is a 202 and returns its body.
func accepted(t *testing.T, rec *httptest.ResponseRecorder) map[string]string {
	t.Helper()
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status %d, body %s; want 202", rec.Code, rec.Body)
	}
	var got map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	return got
}

// TestAcceptanceNotifyBackup: an authenticated POST is a 202 with the id
// decree's socket answered and the machine, and no decree process ran.
func TestAcceptanceNotifyBackup(t *testing.T) {
	f := newFixture(t, exampleConfig(t))
	rec := f.do(t, req{path: "/notify/backup", bearer: secret, body: "disk 3 is full"})
	got := accepted(t, rec)
	emits := f.emits(t)
	if len(emits) != 1 {
		t.Fatalf("%d emits, want 1", len(emits))
	}
	e := emits[0]
	if e.Machine != "notify" || e.Params["title"] != "backup" || e.Params["priority"] != "high" || len(e.Params) != 2 {
		t.Errorf("emit %s", e.Raw)
	}
	if e.Body != "disk 3 is full\n" {
		t.Errorf("body %q", e.Body)
	}
	var answer struct{ ID string }
	json.Unmarshal(f.sock.Requests("emit")[0].Answer, &answer)
	if got["id"] != answer.ID || got["machine"] != "notify" || len(got) != 2 {
		t.Errorf("body %v, want the socket's id %s and machine notify", got, answer.ID)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	if calls := f.stub.Calls(t); len(calls) != 2 {
		t.Errorf("decree calls %q, want only validation's --version and check", calls)
	}
}

// TestGoldenEmits records the exact emit params decree's socket receives
// for each endpoint of the example config, in testdata/emit.golden.
func TestGoldenEmits(t *testing.T) {
	f := newFixture(t, exampleConfig(t))
	cases := []req{
		{path: "/notify", bearer: secret, body: "hello"},
		{path: "/notify/backup", bearer: secret, body: "disk 3 is full"},
		{path: "/notify/disk%203.full_x-y", bearer: secret, body: "two\nlines\n"},
		{path: "/comfy/txt2img/cat_01.png", bearer: comfySecret, body: `{"prompt": "a cat"}`},
		{path: "/notify/keyed", bearer: secret, body: "---\nmachine: other\n---\n", header: http.Header{"Idempotency-Key": {"k1"}}},
	}
	var out strings.Builder
	for i, c := range cases {
		accepted(t, f.do(t, c))
		fmt.Fprintf(&out, "POST %s\n  %s\n\n", c.path, f.emits(t)[i].Raw)
	}
	golden(t, "emit.golden", out.String())
}

func golden(t *testing.T, name, got string) {
	t.Helper()
	path := filepath.Join("testdata", name)
	if *update {
		write(t, path, got)
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (run go test -update to write it)", err)
	}
	if got != string(want) {
		t.Errorf("%s differs; got:\n%s\nwant:\n%s", path, got, want)
	}
}

// TestParamTypes: each param reaches decree as a JSON value of its data's
// type.
func TestParamTypes(t *testing.T) {
	f := newFixture(t, `project: .
endpoints:
  - path: /flags/{note}
    body: optional
    message:
      machine: flags
      params: { count: 0x10, loud: True, note: 'n={{note}};{{note}}' }
`)
	rec := f.do(t, req{path: "/flags/%7B%7Bnote%7D%7D", bearer: secret})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("braces in the default pattern: status %d, want 400", rec.Code)
	}
	accepted(t, f.do(t, req{path: "/flags/x!", bearer: secret}))
	e := f.emits(t)[0]
	if want := `{"machine":"flags","params":{"count":16,"loud":true,"note":"n=x!;x!"},"body":""}`; string(e.Raw) != want {
		t.Errorf("emit %s, want %s", e.Raw, want)
	}
}

// TestTypedPlaceholder is the acceptance criterion: rounds=2 reaches
// decree as the integer 2, for the endpoint's machine, with a body that
// looks like frontmatter unchanged; rounds=two is a 400 naming rounds,
// and nothing reaches decree.
func TestTypedPlaceholder(t *testing.T) {
	f := newFixture(t, `project: .
endpoints:
  - path: /flags/{rounds}
    message:
      machine: flags
      params: { count: '{{rounds}}' }
  - path: /loud/{v}
    message:
      machine: flags
      params: { loud: '{{v}}' }
`)
	body := "---\nmachine: other\n---\nthe body\n"
	accepted(t, f.do(t, req{path: "/flags/2", bearer: secret, body: body}))
	emits := f.emits(t)
	if len(emits) != 1 {
		t.Fatalf("%d emits", len(emits))
	}
	if want := `{"machine":"flags","params":{"count":2},"body":"---\nmachine: other\n---\nthe body\n"}`; string(emits[0].Raw) != want {
		t.Errorf("emit %s, want %s", emits[0].Raw, want)
	}
	for _, p := range []string{"/flags/two", "/flags/2x", "/loud/yes"} {
		rec := f.do(t, req{path: p, bearer: secret, body: body})
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s: status %d, want 400", p, rec.Code)
		}
		msg := errorBody(t, rec)
		if !strings.Contains(msg, "param count") && !strings.Contains(msg, "param loud") {
			t.Errorf("%s: error %q does not name the param", p, msg)
		}
	}
	if n := len(f.emits(t)); n != 1 {
		t.Errorf("%d emits, want only the first", n)
	}
}

func TestStatuses(t *testing.T) {
	cfg := exampleConfig(t) + `
  - path: /quiet
    body: none
    message: { machine: notify }

  - path: /maybe
    body: optional
    message: { machine: notify }
`
	cfg = strings.Replace(cfg, "max_body_bytes: 262144", "max_body_bytes: 16", 1)
	long := strings.Repeat("x", MaxParamBytes+1)
	cases := []struct {
		name   string
		req    req
		status int
		allow  string
		emits  bool
	}{
		{"unknown path", req{path: "/nope", bearer: secret, body: "x"}, 404, "", false},
		{"unknown root", req{path: "/", bearer: secret, body: "x"}, 404, "", false},
		{"two trailing slashes", req{path: "/notify//", bearer: secret, body: "x"}, 404, "", false},
		{"dot segment", req{path: "/x/../notify", bearer: secret, body: "x"}, 404, "", false},
		{"empty parameter", req{path: "/comfy/a//b", bearer: comfySecret, body: "x"}, 404, "", false},
		{"too many segments", req{path: "/notify/a/b", bearer: secret, body: "x"}, 404, "", false},
		{"GET", req{method: "GET", path: "/notify/backup", bearer: secret}, 405, "POST", false},
		{"PUT with slash", req{method: "PUT", path: "/notify/", bearer: secret, body: "x"}, 405, "POST", false},
		{"no bearer", req{path: "/notify/backup", body: "x"}, 401, "", false},
		{"wrong bearer", req{path: "/notify/backup", bearer: strings.Repeat("c", 64), body: "x"}, 401, "", false},
		{"short bearer", req{path: "/notify/backup", bearer: secret[:63], body: "x"}, 401, "", false},
		{"long bearer", req{path: "/notify/backup", bearer: secret + "a", body: "x"}, 401, "", false},
		{"another endpoint's secret", req{path: "/comfy/a/b", bearer: secret, body: "x"}, 401, "", false},
		{"basic auth", req{path: "/notify/backup", body: "x", header: http.Header{"Authorization": {"Basic " + secret}}}, 401, "", false},
		{"no token", req{path: "/notify/backup", body: "x", header: http.Header{"Authorization": {"Bearer"}}}, 401, "", false},
		{"two headers", req{path: "/notify/backup", body: "x", header: http.Header{"Authorization": {"Bearer " + secret, "Bearer " + secret}}}, 401, "", false},
		{"bad parameter", req{path: "/notify/a$b", bearer: secret, body: "x"}, 400, "", false},
		{"parameter too long", req{path: "/comfy/a/" + long, bearer: comfySecret, body: "x"}, 400, "", false},
		{"body required, empty", req{path: "/notify/backup", bearer: secret}, 400, "", false},
		{"body required, blank", req{path: "/notify/backup", bearer: secret, body: " \n\t"}, 400, "", false},
		{"body none, given", req{path: "/quiet", bearer: secret, body: "x"}, 400, "", false},
		{"body not UTF-8", req{path: "/notify/backup", bearer: secret, body: "a\xffb"}, 400, "", false},
		{"body too large", req{path: "/notify/backup", bearer: secret, body: strings.Repeat("x", 17)}, 413, "", false},
		{"body at the cap", req{path: "/notify/backup", bearer: secret, body: strings.Repeat("x", 16)}, 202, "", true},
		{"body none", req{path: "/quiet", bearer: secret}, 202, "", true},
		{"body optional", req{path: "/maybe", bearer: secret}, 202, "", true},
		{"one trailing slash", req{path: "/notify/backup/", bearer: secret, body: "x"}, 202, "", true},
		{"lower-case scheme", req{path: "/notify/backup", body: "x", header: http.Header{"Authorization": {"bearer " + secret}}}, 202, "", true},
		{"parameter at the limit", req{path: "/comfy/a/" + long[1:], bearer: comfySecret, body: "x"}, 202, "", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t, cfg)
			rec := f.do(t, c.req)
			if rec.Code != c.status {
				t.Fatalf("status %d, body %s; want %d", rec.Code, rec.Body, c.status)
			}
			if rec.Code != http.StatusAccepted {
				errorBody(t, rec)
			}
			if got := rec.Header().Get("Allow"); got != c.allow {
				t.Errorf("Allow = %q, want %q", got, c.allow)
			}
			if c.status == 401 && rec.Header().Get("WWW-Authenticate") != "Bearer" {
				t.Errorf("WWW-Authenticate = %q", rec.Header().Get("WWW-Authenticate"))
			}
			if n := len(f.emits(t)); (n > 0) != c.emits {
				t.Errorf("decree got %d emits", n)
			}
		})
	}
}

// TestRejectedRequestsQueueNothing: no rejected request reaches decree.
func TestRejectedRequestsQueueNothing(t *testing.T) {
	f := newFixture(t, strings.Replace(exampleConfig(t), "max_body_bytes: 262144", "max_body_bytes: 8", 1))
	for _, c := range []struct {
		req    req
		status int
	}{
		{req{method: "GET", path: "/notify/backup", bearer: secret}, 405},
		{req{path: "/notify/backup", bearer: strings.Repeat("z", 64), body: "x"}, 401},
		{req{path: "/notify/back%2Fup", bearer: secret, body: "x"}, 400},
		{req{path: "/notify/backup", bearer: secret, body: "disk 3 is full"}, 413},
	} {
		rec := f.do(t, c.req)
		if rec.Code != c.status {
			t.Errorf("%s %s: status %d, want %d", c.req.method, c.req.path, rec.Code, c.status)
		}
		errorBody(t, rec)
	}
	if n := len(f.emits(t)); n != 0 {
		t.Errorf("decree got %d emits", n)
	}
	if calls := f.stub.Calls(t); len(calls) != 2 {
		t.Errorf("decree calls %q, want only validation's --version and check", calls)
	}
}

// TestBodyTooLargeChunked covers a body without Content-Length.
func TestBodyTooLargeChunked(t *testing.T) {
	f := newFixture(t, strings.Replace(exampleConfig(t), "max_body_bytes: 262144", "max_body_bytes: 8", 1))
	r := httptest.NewRequest("POST", "/notify/backup", io.MultiReader(strings.NewReader("12345"), strings.NewReader("6789")))
	r.ContentLength = -1
	r.Header.Set("Authorization", "Bearer "+secret)
	rec := httptest.NewRecorder()
	f.srv.ServeHTTP(rec, r)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status %d, want 413", rec.Code)
	}
	if len(f.emits(t)) != 0 {
		t.Error("decree got an emit")
	}
}

// TestParameterOutsidePattern: a parameter is rejected, never repaired,
// and never reaches decree.
func TestParameterOutsidePattern(t *testing.T) {
	f := newFixture(t, exampleConfig(t))
	for _, p := range []string{
		"/notify/a%2Fb",                      // decodes to a/b
		"/notify/%252F",                      // decoded once: %2F
		"/notify/a;b",                        // outside [A-Za-z0-9 _.-]
		"/notify/" + strings.Repeat("x", 81), // over {1,80}
		"/notify/%C3%A9",                     // é
		"/notify/a%0Ab",                      // newline
		"/comfy/TXT/x",                       // upper case outside [a-z0-9-]
		"/comfy/a/b%20c",                     // space outside [A-Za-z0-9_.-]
	} {
		bearer := secret
		if strings.HasPrefix(p, "/comfy/") {
			bearer = comfySecret
		}
		rec := f.do(t, req{path: p, bearer: bearer, body: "x"})
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s: status %d, want 400", p, rec.Code)
			continue
		}
		if msg := errorBody(t, rec); !strings.Contains(msg, "does not match its pattern") {
			t.Errorf("%s: error %q", p, msg)
		}
	}
	if n := len(f.emits(t)); n != 0 {
		t.Errorf("decree got %d emits", n)
	}
}

func TestTraceContext(t *testing.T) {
	const valid = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	cases := []struct {
		name   string
		header http.Header
		parent string
		state  string
	}{
		{"valid", http.Header{"Traceparent": {valid}}, valid, ""},
		{"valid with state", http.Header{"Traceparent": {valid}, "Tracestate": {"rojo=00f067aa0ba902b7, congo=t61rcWkgMzE", "vendor@sys=x"}}, valid, "rojo=00f067aa0ba902b7,congo=t61rcWkgMzE,vendor@sys=x"},
		{"future version with more fields", http.Header{"Traceparent": {"cc-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-what"}}, "cc-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-what", ""},
		{"invalid state dropped", http.Header{"Traceparent": {valid}, "Tracestate": {"Bad Key=1"}}, valid, ""},
		{"duplicate state key", http.Header{"Traceparent": {valid}, "Tracestate": {"a=1,a=2"}}, valid, ""},
		{"state without parent", http.Header{"Tracestate": {"a=1"}}, "", ""},
		{"garbage", http.Header{"Traceparent": {"garbage"}, "Tracestate": {"a=1"}}, "", ""},
		{"upper case hex", http.Header{"Traceparent": {strings.ToUpper(valid)}}, "", ""},
		{"zero trace id", http.Header{"Traceparent": {"00-00000000000000000000000000000000-00f067aa0ba902b7-01"}}, "", ""},
		{"zero parent id", http.Header{"Traceparent": {"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01"}}, "", ""},
		{"version ff", http.Header{"Traceparent": {"ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}}, "", ""},
		{"version 00 with more fields", http.Header{"Traceparent": {valid + "-x"}}, "", ""},
		{"two parents", http.Header{"Traceparent": {valid, valid}}, "", ""},
		{"injected newline", http.Header{"Traceparent": {valid + "\nDECREE_X=1"}}, "", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t, exampleConfig(t))
			accepted(t, f.do(t, req{path: "/notify/backup", bearer: secret, body: "x", header: c.header}))
			e := f.emits(t)[0]
			if e.Traceparent != c.parent || e.Tracestate != c.state {
				t.Errorf("traceparent %q, tracestate %q; want %q, %q", e.Traceparent, e.Tracestate, c.parent, c.state)
			}
		})
	}
}

// TestIdempotencyKey is the acceptance criterion: the same request twice
// with Idempotency-Key: k1 is 202 twice with one id, both echo the header,
// and decree queued one message.
func TestIdempotencyKey(t *testing.T) {
	f := newFixture(t, exampleConfig(t))
	r := req{path: "/notify/backup", bearer: secret, body: "x", header: http.Header{"Idempotency-Key": {"k1"}}}
	first := f.do(t, r)
	second := f.do(t, r)
	a, b := accepted(t, first), accepted(t, second)
	if a["id"] != b["id"] || a["id"] == "" {
		t.Errorf("ids %q and %q, want one", a["id"], b["id"])
	}
	for _, rec := range []*httptest.ResponseRecorder{first, second} {
		if got := rec.Header().Get("Idempotency-Key"); got != "k1" {
			t.Errorf("Idempotency-Key %q, want k1 echoed", got)
		}
	}
	if q := f.sock.Queued("notify"); q != 1 {
		t.Errorf("decree queued %d, want 1", q)
	}
	for _, e := range f.emits(t) {
		if e.IdempotencyKey != "http:/notify/{title}:k1" {
			t.Errorf("idempotency_key %q", e.IdempotencyKey)
		}
	}
	// Another endpoint's key k1 is another key.
	other := accepted(t, f.do(t, req{path: "/notify", bearer: secret, body: "x", header: http.Header{"Idempotency-Key": {"k1"}}}))
	if other["id"] == a["id"] {
		t.Error("two endpoints share a key")
	}
	// No header, no key and no echo.
	rec := f.do(t, req{path: "/notify/backup", bearer: secret, body: "x"})
	accepted(t, rec)
	if _, ok := rec.Header()["Idempotency-Key"]; ok {
		t.Error("Idempotency-Key echoed without one")
	}
}

func TestIdempotencyKeyInvalid(t *testing.T) {
	f := newFixture(t, exampleConfig(t))
	room := 255 - len("http:/notify/{title}:")
	for name, h := range map[string][]string{
		"empty":         {""},
		"two":           {"a", "b"},
		"control":       {"a\tb"},
		"non-ASCII":     {"é"},
		"256":           {strings.Repeat("k", 256)},
		"over the room": {strings.Repeat("k", room+1)},
	} {
		rec := f.do(t, req{path: "/notify/backup", bearer: secret, body: "x", header: http.Header{"Idempotency-Key": h}})
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s: status %d, want 400", name, rec.Code)
			continue
		}
		if msg := errorBody(t, rec); !strings.Contains(msg, "Idempotency-Key") {
			t.Errorf("%s: error %q", name, msg)
		}
	}
	if n := len(f.emits(t)); n != 0 {
		t.Errorf("decree got %d emits", n)
	}
	for _, k := range []string{"a b ~!", strings.Repeat("k", room)} {
		rec := f.do(t, req{path: "/notify/backup", bearer: secret, body: "x", header: http.Header{"Idempotency-Key": {k}}})
		accepted(t, rec)
	}
}

// TestQueueFull is the acceptance criterion: a machine with queue: 1 and
// one message waiting answers 503 with Retry-After: 1, and nothing is
// queued; decree is not even asked.
func TestQueueFull(t *testing.T) {
	f := newFixture(t, exampleConfig(t))
	f.sock.SetQueue("notify", 1)
	waitFor(t, "notify's bound", func() bool { n, b, _ := f.client.Available("notify"); return b && n == 1 })
	accepted(t, f.do(t, req{path: "/notify/backup", bearer: secret, body: "x"}))
	waitFor(t, "0 credits", func() bool { n, _, _ := f.client.Available("notify"); return n == 0 })

	rec := f.do(t, req{path: "/notify/backup", bearer: secret, body: "x"})
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") != "1" {
		t.Fatalf("status %d, Retry-After %q; want 503, 1", rec.Code, rec.Header().Get("Retry-After"))
	}
	if msg := errorBody(t, rec); msg != queueFull {
		t.Errorf("error %q", msg)
	}
	if q, n := f.sock.Queued("notify"), len(f.emits(t)); q != 1 || n != 1 {
		t.Errorf("%d queued, %d emits; want 1, 1: the gate answers at once", q, n)
	}
	// Another machine is not affected.
	accepted(t, f.do(t, req{path: "/comfy/a/b", bearer: comfySecret, body: "x"}))
	// A claim makes room.
	f.sock.Claim("notify")
	waitFor(t, "a credit", func() bool { n, _, _ := f.client.Available("notify"); return n == 1 })
	accepted(t, f.do(t, req{path: "/notify/backup", bearer: secret, body: "x"}))
}

// TestSocketFailures: what decree's socket answers, and its silence, as
// SPEC.md §4 step 7 maps them.
func TestSocketFailures(t *testing.T) {
	cases := []struct {
		name   string
		setup  func(t *testing.T, f *fixture)
		status int
		msg    string
	}{
		{"invalid params", func(t *testing.T, f *fixture) {
			f.sock.Fail("emit", &decreetest.RPCError{Code: -32602, Message: "Invalid params", Data: "param `priority` must be of type `int`"})
		}, 400, "param `priority` must be of type `int`"},
		{"invalid params without data", func(t *testing.T, f *fixture) {
			f.sock.Fail("emit", &decreetest.RPCError{Code: -32602, Message: "Invalid params"})
		}, 400, "Invalid params"},
		{"queue full", func(t *testing.T, f *fixture) {
			f.sock.Fail("emit", &decreetest.RPCError{Code: -32001, Message: "Queue full", Data: map[string]any{"machine": "notify", "queue": 3}})
		}, 503, queueFull},
		{"internal", func(t *testing.T, f *fixture) {
			f.sock.Fail("emit", &decreetest.RPCError{Code: -32603, Message: "Internal error", Data: "secret detail"})
		}, 503, queueFailed},
		{"method not found", func(t *testing.T, f *fixture) {
			f.sock.Fail("emit", &decreetest.RPCError{Code: -32601, Message: "Method not found"})
		}, 503, queueFailed},
		{"no answer in time", func(t *testing.T, f *fixture) {
			f.sock.SetDelay("emit", 500*time.Millisecond)
			f.srv.EmitTimeout = 100 * time.Millisecond
		}, 503, noAnswer},
		{"not connected", func(t *testing.T, f *fixture) {
			f.sock.Close()
			waitFor(t, "disconnected", func() bool { ok, _ := f.client.State(); return !ok })
		}, 503, notConnected},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t, exampleConfig(t))
			f.sock.SetQueue("notify", 3)
			waitFor(t, "notify's bound", func() bool { n, b, _ := f.client.Available("notify"); return b && n == 3 })
			c.setup(t, f)
			rec := f.do(t, req{path: "/notify/backup", bearer: secret, body: "x"})
			if rec.Code != c.status {
				t.Fatalf("status %d, body %s; want %d", rec.Code, rec.Body, c.status)
			}
			if msg := errorBody(t, rec); msg != c.msg {
				t.Errorf("error %q, want %q", msg, c.msg)
			}
			if c.status == 503 && rec.Header().Get("Retry-After") != "1" {
				t.Errorf("Retry-After %q, want 1", rec.Header().Get("Retry-After"))
			}
			if c.status == 503 && c.name != "queue full" && c.name != "not connected" {
				// Its credit is returned.
				if n, _, _ := f.client.Available("notify"); n != 3 {
					t.Errorf("%d credits, want 3", n)
				}
			}
		})
	}
}

// TestSharedGate: two endpoints feeding one machine draw from one count.
func TestSharedGate(t *testing.T) {
	f := newFixture(t, exampleConfig(t))
	f.sock.SetQueue("notify", 1)
	f.sock.SetDelay("emit", 300*time.Millisecond)
	waitFor(t, "notify's bound", func() bool { n, b, _ := f.client.Available("notify"); return b && n == 1 })
	done := make(chan int)
	go func() { done <- f.do(t, req{path: "/notify/backup", bearer: secret, body: "x"}).Code }()
	waitFor(t, "an emit in flight", func() bool { n, _, _ := f.client.Available("notify"); return n == 0 })
	rec := f.do(t, req{path: "/notify", bearer: secret, body: "x"})
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("the other endpoint: status %d, want 503", rec.Code)
	}
	if code := <-done; code != http.StatusAccepted {
		t.Errorf("the first: status %d", code)
	}
}

// TestNoSocket: a Server without a client answers 503 to emit.
func TestNoSocket(t *testing.T) {
	f := newFixture(t, exampleConfig(t))
	srv, err := New(f.cfg, Options{})
	if err != nil {
		t.Fatal(err)
	}
	srv.Logger = f.srv.Logger
	f.srv = srv
	rec := f.do(t, req{path: "/notify/backup", bearer: secret, body: "x"})
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") != "1" {
		t.Errorf("status %d, Retry-After %q", rec.Code, rec.Header().Get("Retry-After"))
	}
}
