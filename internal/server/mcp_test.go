package server

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/decreetest"
)

// mcpConfig has two emit endpoints offered as tools, a reply endpoint (which is no tool),
// and the MCP endpoint answering runs of review.
const mcpConfig = `daemon: { enabled: false }
mcp: { reply_machines: [review] }
endpoints:
  - path: /notify
    mcp: true
    message: { machine: notify }
  - path: /flags/{count}/{loud}
    mcp: true
    body: optional
    message:
      machine: flags
      params: { count: "{{count}}", loud: "{{loud}}", note: "n {{count}}" }
  - path: /approve/{wait_id}
    action: reply
    reply: { to: "{{wait_id}}", event: approve }
`

const (
	reviewRun = "20261206T101010.000001Z-aaaaaa"
	notifyRun = "20261206T101010.000002Z-bbbbbb"
	// unknownRun is a run id decree has no run for.
	unknownRun = "20261206T101010.000003Z-cccccc"
)

// mcpEnv is a fixture served over HTTP, with the MCP server's event
// stream running, and a way to connect clients to it.
type mcpEnv struct {
	*fixture
	http *httptest.Server
	live *Live
	logs *syncBuffer
}

// syncBuffer is a log destination tests read while the server writes.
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

func newMCPEnv(t *testing.T, cfg string) *mcpEnv {
	t.Helper()
	f := newFixture(t, cfg)
	logs := &syncBuffer{}
	f.srv.Logger = slog.New(slog.NewJSONHandler(logs, nil))
	l := f.live(t)
	l.Logger = f.srv.Logger
	m := f.srv.MCP()
	if m == nil {
		t.Fatal("no MCP server for a config with an mcp: block")
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); m.Run(ctx) }()
	hs := httptest.NewServer(l)
	t.Cleanup(func() { cancel(); <-done; hs.Close() })
	waitFor(t, "the MCP event subscription", func() bool { return f.sock.Subscribers() == 1 })
	return &mcpEnv{fixture: f, http: hs, live: l, logs: logs}
}

// bearer adds an Authorization header to each request.
type bearerRT struct {
	token string
	next  http.RoundTripper
}

func (b bearerRT) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+b.token)
	return b.next.RoundTrip(r)
}

// connect opens an authenticated MCP session.
func (e *mcpEnv) connect(t *testing.T, opts *mcp.ClientOptions) *mcp.ClientSession {
	t.Helper()
	c := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, opts)
	tr := &mcp.StreamableClientTransport{
		Endpoint:   e.http.URL + config.DefaultMCPPath,
		HTTPClient: &http.Client{Transport: bearerRT{mcpSecret, http.DefaultTransport}},
		MaxRetries: -1,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cs, err := c.Connect(ctx, tr, nil)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { cs.Close() })
	return cs
}

func call(t *testing.T, cs *mcp.ClientSession, name string, args any) *mcp.CallToolResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatalf("call %s: %v", name, err)
	}
	return res
}

// structured is a result's structured content as a map.
func structured(t *testing.T, res *mcp.CallToolResult) map[string]any {
	t.Helper()
	raw, err := json.Marshal(res.StructuredContent)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("structured content %s: %v", raw, err)
	}
	return m
}

func text(res *mcp.CallToolResult) string {
	var out []string
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok {
			out = append(out, tc.Text)
		}
	}
	return strings.Join(out, "\n")
}

// toolErr checks res is a tool error of code and returns its text.
func toolErr(t *testing.T, res *mcp.CallToolResult, code int) string {
	t.Helper()
	if !res.IsError {
		t.Fatalf("result %s is not an error", text(res))
	}
	sc := structured(t, res)
	if got, _ := sc["code"].(float64); int(got) != code {
		t.Errorf("code %v, want %d (%s)", sc["code"], code, text(res))
	}
	if retry, _ := sc["retry"].(bool); retry != (code == MCPCodeRetryLater) {
		t.Errorf("retry %v for code %d", sc["retry"], code)
	}
	return text(res)
}

func listTools(t *testing.T, cs *mcp.ClientSession) map[string]*mcp.Tool {
	t.Helper()
	res, err := cs.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]*mcp.Tool{}
	for _, tl := range res.Tools {
		out[tl.Name] = tl
	}
	return out
}

func toolNames(tools map[string]*mcp.Tool) []string {
	var out []string
	for n := range tools {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// schemaOf is a tool's input schema as a map.
func schemaOf(t *testing.T, tl *mcp.Tool) map[string]any {
	t.Helper()
	raw, err := json.Marshal(tl.InputSchema)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func propType(schema map[string]any, prop string) string {
	props, _ := schema["properties"].(map[string]any)
	p, _ := props[prop].(map[string]any)
	typ, _ := p["type"].(string)
	return typ
}

// TestMCPAcceptanceTools is the first acceptance criterion of 16: with two
// emit endpoints and reply_machines [review], an authenticated client
// sees one tool per endpoint with its params' schema, run_status and
// reply_review, and no other reply tool.
func TestMCPAcceptanceTools(t *testing.T) {
	e := newMCPEnv(t, mcpConfig)
	cs := e.connect(t, nil)
	tools := listTools(t, cs)
	want := []string{"flags__count___loud", "notify", "reply_review", "run_status"}
	if got := toolNames(tools); !slices.Equal(got, want) {
		t.Fatalf("tools %v, want %v", got, want)
	}

	notify := schemaOf(t, tools["notify"])
	if req, _ := notify["required"].([]any); len(req) != 1 || req[0] != "body" {
		t.Errorf("notify requires %v, want body alone (its body is required)", notify["required"])
	}
	if propType(notify, "body") != "string" || propType(notify, "idempotency_key") != "string" {
		t.Errorf("notify schema %v", notify)
	}
	if notify["additionalProperties"] != false {
		t.Errorf("notify takes other properties: %v", notify)
	}

	flags := schemaOf(t, tools["flags__count___loud"])
	if propType(flags, "count") != "integer" || propType(flags, "loud") != "boolean" {
		t.Errorf("flags schema %v: count and loud are typed from the machine's data", flags)
	}
	if req, _ := flags["required"].([]any); len(req) != 2 {
		t.Errorf("flags requires %v, want count and loud (its body is optional)", flags["required"])
	}
	if desc := tools["notify"].Description; !strings.Contains(desc, "times out may have queued") || !strings.Contains(desc, "/notify") || !strings.Contains(desc, "notify") {
		t.Errorf("notify's description %q", desc)
	}

	reply := schemaOf(t, tools["reply_review"])
	if propType(reply, "to") != "string" || propType(reply, "event") != "string" || propType(reply, "note") != "string" {
		t.Errorf("reply_review schema %v", reply)
	}
	if propType(schemaOf(t, tools["run_status"]), "id") != "string" {
		t.Errorf("run_status schema %v", schemaOf(t, tools["run_status"]))
	}
}

// TestMCPNoReplyToolsByDefault: with no reply_machines, there is no reply
// tool, and run_status needs no status endpoint.
func TestMCPNoReplyToolsByDefault(t *testing.T) {
	e := newMCPEnv(t, strings.Replace(mcpConfig, "mcp: { reply_machines: [review] }", "mcp: {}", 1))
	tools := listTools(t, e.connect(t, nil))
	if got := toolNames(tools); !slices.Equal(got, []string{"flags__count___loud", "notify", "run_status"}) {
		t.Errorf("tools %v", got)
	}
}

// TestMCPAcceptanceEmit is the second acceptance criterion of 16: valid
// params queue a message whose run id the stub answered; a param of the
// wrong type is rejected before reaching the stub.
func TestMCPAcceptanceEmit(t *testing.T) {
	e := newMCPEnv(t, mcpConfig)
	cs := e.connect(t, nil)

	res := call(t, cs, "flags__count___loud", map[string]any{"count": 2, "loud": true, "body": "hi", "idempotency_key": "k1"})
	if res.IsError {
		t.Fatalf("error: %s", text(res))
	}
	got := structured(t, res)
	emits := e.emits(t)
	if len(emits) != 1 {
		t.Fatalf("%d emits, want 1", len(emits))
	}
	if id, _ := got["id"].(string); id == "" || got["machine"] != "flags" {
		t.Errorf("result %v, want the run id and machine flags", got)
	}
	var answer struct{ ID string }
	json.Unmarshal(e.sock.Requests("emit")[0].Answer, &answer)
	if got["id"] != answer.ID {
		t.Errorf("id %v, want the stub's %s", got["id"], answer.ID)
	}
	want := `{"machine":"flags","params":{"count":2,"loud":true,"note":"n 2"},"body":"hi\n","idempotency_key":"mcp:/flags/{count}/{loud}:k1"}`
	if string(emits[0].Raw) != want {
		t.Errorf("emit %s\nwant %s", emits[0].Raw, want)
	}

	for _, bad := range []map[string]any{
		{"count": "two", "loud": true},
		{"count": 2.5, "loud": true},
		{"count": 2, "loud": "yes"},
		{"count": 2},
		{"count": 2, "loud": true, "machine": "other"},
		{"count": 2, "loud": true, "idempotency_key": ""},
		{"count": 2, "loud": true, "idempotency_key": "tab\there"},
	} {
		res := call(t, cs, "flags__count___loud", bad)
		toolErr(t, res, MCPCodeRefused)
	}
	if n := len(e.sock.Requests("emit")); n != 1 {
		t.Errorf("%d emits reached the stub, want only the first", n)
	}
}

// TestMCPEmitHTTPRules: a tool takes no more than its endpoint does: the
// pattern, the body rule and size, and the conversion apply as for HTTP.
func TestMCPEmitHTTPRules(t *testing.T) {
	cfg := strings.Replace(mcpConfig, "daemon: { enabled: false }", "daemon: { enabled: false }\nlimits: { max_body_bytes: 8 }", 1) + `  - path: /comfy/{type}
    mcp: true
    patterns: { type: "[a-z]+" }
    body: none
    message: { machine: comfy_image, params: { workflow: "{{type}}" } }
`
	e := newMCPEnv(t, cfg)
	cs := e.connect(t, nil)
	cases := []struct {
		name, tool string
		args       map[string]any
		ok         bool
	}{
		{"body at the cap", "notify", map[string]any{"body": "12345678"}, true},
		{"body over the cap", "notify", map[string]any{"body": "123456789"}, false},
		{"body blank", "notify", map[string]any{"body": " \n"}, false},
		{"body missing", "notify", map[string]any{}, false},
		{"pattern", "comfy__type", map[string]any{"type": "txt2img"}, false},
		{"pattern ok", "comfy__type", map[string]any{"type": "txt"}, true},
		{"no body allowed", "comfy__type", map[string]any{"type": "txt", "body": "x"}, false},
		{"negative integer", "flags__count___loud", map[string]any{"count": -3, "loud": false}, true},
		{"integer out of range", "flags__count___loud", map[string]any{"count": json.Number("99999999999999999999"), "loud": false}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			before := len(e.sock.Requests("emit"))
			res := call(t, cs, c.tool, c.args)
			after := len(e.sock.Requests("emit"))
			if c.ok {
				if res.IsError || after != before+1 {
					t.Fatalf("error %v (%s), %d emits", res.IsError, text(res), after-before)
				}
				return
			}
			toolErr(t, res, MCPCodeRefused)
			if after != before {
				t.Errorf("a refused call reached the stub")
			}
		})
	}
}

// TestMCPAcceptanceQueueFull is the third acceptance criterion of 16: a
// machine whose queue is full answers a tool error to retry later, and
// nothing is queued.
func TestMCPAcceptanceQueueFull(t *testing.T) {
	e := newMCPEnv(t, mcpConfig)
	e.sock.SetQueue("notify", 0)
	waitFor(t, "notify's credits at 0", func() bool { n, bounded, ok := e.client.Available("notify"); return ok && bounded && n == 0 })
	cs := e.connect(t, nil)
	res := call(t, cs, "notify", map[string]any{"body": "x"})
	msg := toolErr(t, res, MCPCodeRetryLater)
	if !strings.Contains(msg, "try again later") {
		t.Errorf("message %q does not say to retry later", msg)
	}
	if n := len(e.sock.Requests("emit")); n != 0 || e.sock.Queued("notify") != 0 {
		t.Errorf("%d emits sent, %d queued; want none", n, e.sock.Queued("notify"))
	}

	// decree's own -32001, past the gate, is the same.
	e.sock.SetQueue("notify", 5)
	waitFor(t, "notify's credits", func() bool { n, _, _ := e.client.Available("notify"); return n > 0 })
	e.sock.Fail("emit", &decreetest.RPCError{Code: -32001, Message: "Queue full"})
	toolErr(t, call(t, cs, "notify", map[string]any{"body": "x"}), MCPCodeRetryLater)
	// And decree's -32602 is a refusal with its message. (decree's
	// -32001 set the gate to 0 until the next credits notification.)
	e.sock.SetQueue("notify", 5)
	waitFor(t, "notify's credits", func() bool { n, _, _ := e.client.Available("notify"); return n > 0 })
	e.sock.Fail("emit", &decreetest.RPCError{Code: -32602, Message: "Invalid params", Data: "param x is bad"})
	if msg := toolErr(t, call(t, cs, "notify", map[string]any{"body": "x"}), MCPCodeRefused); !strings.Contains(msg, "param x is bad") {
		t.Errorf("message %q lacks decree's", msg)
	}
	// No daemon: retry later.
	e.sock.Fail("emit", nil)
	e.sock.Close()
	waitFor(t, "the socket down", func() bool { c, _ := e.client.State(); return !c })
	toolErr(t, call(t, cs, "notify", map[string]any{"body": "x"}), MCPCodeRetryLater)
}

// mcpPost sends one MCP request to path with the given bearer.
func mcpPost(t *testing.T, h http.Handler, path, token string) *httptest.ResponseRecorder {
	t.Helper()
	body := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}`
	r := httptest.NewRequest(http.MethodPost, "http://decree-go.test"+path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Accept", "application/json, text/event-stream")
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	return rec
}

// TestMCPAcceptanceUnauthorized is the fourth acceptance criterion of 16:
// a request to the MCP path without the secret is a 401, charged to the
// failure budget; authentication comes before rate_max, as SPEC §4 orders
// it.
func TestMCPAcceptanceUnauthorized(t *testing.T) {
	cfg := strings.Replace(mcpConfig, "daemon: { enabled: false }", "daemon: { enabled: false }\nlimits: { rate_max: 2, rate_fail_max: 2 }", 1)
	f := newFixture(t, cfg)
	for _, token := range []string{"", secret} {
		rec := mcpPost(t, f.srv, "/mcp", token)
		if rec.Code != http.StatusUnauthorized || rec.Header().Get("WWW-Authenticate") != "Bearer" {
			t.Fatalf("bearer %q: status %d, %v; want 401 with WWW-Authenticate", token, rec.Code, rec.Header())
		}
		errorBody(t, rec)
	}
	// The failure budget is spent: a third is a 429, not a 401.
	if rec := mcpPost(t, f.srv, "/mcp", ""); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("third unauthenticated: status %d, want 429", rec.Code)
	}
	// rate_max is untouched by those: two authenticated requests pass.
	for i := range 2 {
		if rec := mcpPost(t, f.srv, "/mcp", mcpSecret); rec.Code != http.StatusOK {
			t.Fatalf("authenticated %d: status %d, body %s", i, rec.Code, rec.Body)
		}
	}
	// And then rate_max is exhausted: 429 with Retry-After.
	rec := mcpPost(t, f.srv, "/mcp", mcpSecret)
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("third authenticated: status %d, Retry-After %q; want 429", rec.Code, rec.Header().Get("Retry-After"))
	}
}

// TestMCPRouting: the MCP path answers POST, GET and DELETE, another
// method is a 405, and a path below it is unknown.
func TestMCPRouting(t *testing.T) {
	f := newFixture(t, mcpConfig)
	rec := f.do(t, req{method: http.MethodPut, path: "/mcp", bearer: mcpSecret})
	if rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") != "GET, HEAD, POST, DELETE" {
		t.Errorf("PUT: status %d, Allow %q", rec.Code, rec.Header().Get("Allow"))
	}
	if rec := f.do(t, req{path: "/mcp/x", bearer: mcpSecret}); rec.Code != http.StatusNotFound {
		t.Errorf("POST /mcp/x: status %d, want 404", rec.Code)
	}
	// Another endpoint's PUT is still POST alone.
	if rec := f.do(t, req{method: http.MethodPut, path: "/notify", bearer: secret}); rec.Header().Get("Allow") != "POST" {
		t.Errorf("PUT /notify: Allow %q", rec.Header().Get("Allow"))
	}
	if rec := mcpPost(t, f.srv, "/mcp/", mcpSecret); rec.Code != http.StatusOK {
		t.Errorf("one trailing slash: status %d", rec.Code)
	}
}

// TestMCPOversizedRequest: an MCP request is capped by max_body_bytes.
func TestMCPOversizedRequest(t *testing.T) {
	cfg := strings.Replace(mcpConfig, "daemon: { enabled: false }", "daemon: { enabled: false }\nlimits: { max_body_bytes: 16 }", 1)
	f := newFixture(t, cfg)
	big := strings.Repeat("x", int(mcpMaxRequestBytes(16))+1)
	r := httptest.NewRequest(http.MethodPost, "http://decree-go.test/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping","params":{"x":"`+big+`"}}`))
	r.Header.Set("Authorization", "Bearer "+mcpSecret)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Accept", "application/json, text/event-stream")
	rec := httptest.NewRecorder()
	f.srv.ServeHTTP(rec, r)
	if rec.Code < 400 {
		t.Errorf("status %d for a request over the cap", rec.Code)
	}
}

// TestMCPRunStatus: run_status answers decree status's output, a refusal
// for an unknown run, and a retry for a failure.
func TestMCPRunStatus(t *testing.T) {
	e := newMCPEnv(t, mcpConfig)
	e.stub.SetStatus(t, statusRunID, statusJSON)
	cs := e.connect(t, nil)
	res := call(t, cs, "run_status", map[string]any{"id": statusRunID})
	if res.IsError || text(res) != statusJSON {
		t.Errorf("result %v %q, want the status unchanged", res.IsError, text(res))
	}
	if msg := toolErr(t, call(t, cs, "run_status", map[string]any{"id": unknownRun}), MCPCodeRefused); !strings.Contains(msg, "no such run") {
		t.Errorf("unknown run: %q", msg)
	}
	toolErr(t, call(t, cs, "run_status", map[string]any{"id": "-x y"}), MCPCodeRefused)
	e.stub.FailStatus(t, "error: disk on fire")
	toolErr(t, call(t, cs, "run_status", map[string]any{"id": statusRunID}), MCPCodeRetryLater)
	if strings.Contains(e.logs.String(), statusRunID) {
		t.Errorf("a run id was logged:\n%s", e.logs)
	}
}

// runStatusOf is a run's status as decree prints it, top-level machine
// included.
func runStatusOf(id, machine string) string {
	return `{"id":"` + id + `","machine":"` + machine + `","status":"waiting","state":"approval","events":[]}`
}

// TestMCPReplyAllowlist: reply_review answers runs of review only,
// checked with decree status; a run of another machine and an unknown
// run are refused with the same text and never reach the stub; a wait id
// is rejected by the schema.
func TestMCPReplyAllowlist(t *testing.T) {
	e := newMCPEnv(t, mcpConfig)
	e.stub.SetStatus(t, reviewRun, runStatusOf(reviewRun, "review"))
	e.stub.SetStatus(t, notifyRun, runStatusOf(notifyRun, "notify"))
	cs := e.connect(t, nil)

	res := call(t, cs, "reply_review", map[string]any{"to": reviewRun, "event": "approve", "note": "ok"})
	if res.IsError {
		t.Fatalf("error: %s", text(res))
	}
	replies := e.replies(t)
	if len(replies) != 1 || replies[0].To != reviewRun || replies[0].Event != "approve" || replies[0].Note == nil || *replies[0].Note != "ok" {
		t.Fatalf("replies %+v", replies)
	}
	if got := structured(t, res); got["to"] != reviewRun || got["event"] != "approve" || got["id"] == "" {
		t.Errorf("result %v", got)
	}

	other := toolErr(t, call(t, cs, "reply_review", map[string]any{"to": notifyRun, "event": "approve"}), MCPCodeRefused)
	unknown := toolErr(t, call(t, cs, "reply_review", map[string]any{"to": unknownRun, "event": "approve"}), MCPCodeRefused)
	if strings.Replace(other, notifyRun, "ID", 1) != strings.Replace(unknown, unknownRun, "ID", 1) {
		t.Errorf("another machine's run %q and an unknown run %q are told apart", other, unknown)
	}
	toolErr(t, call(t, cs, "reply_review", map[string]any{"to": reviewRun + ".w1", "event": "approve"}), MCPCodeRefused)
	toolErr(t, call(t, cs, "reply_review", map[string]any{"to": reviewRun}), MCPCodeRefused)
	if n := len(e.sock.Requests("reply")); n != 1 {
		t.Errorf("%d replies reached the stub, want 1", n)
	}

	// decree refuses a second reply: not to retry.
	e.sock.Fail("reply", &decreetest.RPCError{Code: -32602, Message: "Invalid params", Data: "the run already has a reply"})
	if msg := toolErr(t, call(t, cs, "reply_review", map[string]any{"to": reviewRun, "event": "approve"}), MCPCodeRefused); !strings.Contains(msg, "already has a reply") {
		t.Errorf("message %q", msg)
	}
	e.sock.Fail("reply", nil)
	// decree status failing: retry later, and nothing is sent.
	e.stub.FailStatus(t, "error: disk on fire")
	toolErr(t, call(t, cs, "reply_review", map[string]any{"to": reviewRun, "event": "approve"}), MCPCodeRetryLater)
	if n := len(e.sock.Requests("reply")); n != 2 {
		t.Errorf("%d replies reached the stub, want 2", n)
	}
	// No other reply tool exists.
	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: "reply_notify", Arguments: map[string]any{"to": notifyRun, "event": "approve"}})
	if err == nil && !res.IsError {
		t.Errorf("reply_notify answered: %s", text(res))
	}
	if n := len(e.sock.Requests("reply")); n != 2 {
		t.Errorf("%d replies reached the stub, want 2", n)
	}
}

// TestMCPAcceptanceResourceUpdate is the fifth acceptance criterion of
// 16: a client subscribed to decree://runs/<id> receives a resource update
// when the stub sends that run's run_finished event, and none for another
// run's.
func TestMCPAcceptanceResourceUpdate(t *testing.T) {
	e := newMCPEnv(t, mcpConfig)
	updates := make(chan string, 16)
	cs := e.connect(t, &mcp.ClientOptions{
		ResourceUpdatedHandler: func(_ context.Context, r *mcp.ResourceUpdatedNotificationRequest) {
			updates <- r.Params.URI
		},
	})
	uri := RunURIPrefix + reviewRun
	if err := cs.Subscribe(context.Background(), &mcp.SubscribeParams{URI: uri}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	e.sock.SendEvent("notify", notifyRun, decreetest.EventLine(notifyRun, "notify", 3, "run_finished", "2026-12-06T10:10:11Z"))
	e.sock.SendEvent("review", reviewRun, decreetest.EventLine(reviewRun, "review", 4, "run_finished", "2026-12-06T10:10:12Z"))
	select {
	case got := <-updates:
		if got != uri {
			t.Errorf("update for %s, want %s", got, uri)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no resource update for the run's run_finished")
	}
	select {
	case got := <-updates:
		t.Errorf("another update, for %s", got)
	case <-time.After(100 * time.Millisecond):
	}

	// Only a run's resource can be subscribed to.
	if err := cs.Subscribe(context.Background(), &mcp.SubscribeParams{URI: AttentionURIPrefix + "x.md"}); err == nil {
		t.Error("subscribed to an attention file")
	}
}

// TestMCPEventsResubscribe: after the socket restarts, the event stream
// subscribes again from its cursor, and updates still arrive.
func TestMCPEventsResubscribe(t *testing.T) {
	e := newMCPEnv(t, mcpConfig)
	updates := make(chan string, 16)
	cs := e.connect(t, &mcp.ClientOptions{
		ResourceUpdatedHandler: func(_ context.Context, r *mcp.ResourceUpdatedNotificationRequest) { updates <- r.Params.URI },
	})
	if err := cs.Subscribe(context.Background(), &mcp.SubscribeParams{URI: RunURIPrefix + reviewRun}); err != nil {
		t.Fatal(err)
	}
	e.sock.Restart(t)
	waitFor(t, "the MCP event subscription again", func() bool { return e.sock.Subscribers() == 1 })
	e.sock.SendEvent("review", reviewRun, decreetest.EventLine(reviewRun, "review", 1, "run_finished", "2026-12-06T10:10:12Z"))
	select {
	case <-updates:
	case <-time.After(5 * time.Second):
		t.Fatal("no update after the socket restarted")
	}
}

// TestMCPResources: a run's status and the attention files, read-only;
// a dotfile and a symlink out of the folder are neither listed nor read.
func TestMCPResources(t *testing.T) {
	e := newMCPEnv(t, mcpConfig)
	att := filepath.Join(e.proj, ".decree", "attention")
	write(t, filepath.Join(att, reviewRun+".md"), "---\nkind: run\n---\nWaits for approve or reject.\n")
	write(t, filepath.Join(att, ".hidden.md"), "secret")
	write(t, filepath.Join(e.proj, "outside.md"), "outside")
	if err := os.Symlink(filepath.Join(e.proj, "outside.md"), filepath.Join(att, "link.md")); err != nil {
		t.Fatal(err)
	}
	e.stub.SetStatus(t, statusRunID, statusJSON)
	cs := e.connect(t, nil)
	ctx := context.Background()

	lr, err := cs.ListResources(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	var uris []string
	for _, r := range lr.Resources {
		uris = append(uris, r.URI)
	}
	if want := []string{AttentionURIPrefix + reviewRun + ".md"}; !slices.Equal(uris, want) {
		t.Errorf("resources %v, want %v", uris, want)
	}
	rr, err := cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: AttentionURIPrefix + reviewRun + ".md"})
	if err != nil || len(rr.Contents) != 1 || !strings.Contains(rr.Contents[0].Text, "Waits for approve") {
		t.Fatalf("read attention: %v %+v", err, rr)
	}
	for _, name := range []string{".hidden.md", "link.md", "missing.md", "..%2fx"} {
		if _, err := cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: AttentionURIPrefix + name}); err == nil {
			t.Errorf("read %s", name)
		}
	}
	rr, err = cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: RunURIPrefix + statusRunID})
	if err != nil || len(rr.Contents) != 1 || rr.Contents[0].Text != statusJSON || rr.Contents[0].MIMEType != "application/json" {
		t.Fatalf("read run: %v %+v", err, rr)
	}
	if _, err := cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: RunURIPrefix + unknownRun}); err == nil {
		t.Error("read an unknown run")
	}
	tl, err := cs.ListResourceTemplates(ctx, nil)
	if err != nil || len(tl.ResourceTemplates) != 2 {
		t.Errorf("templates: %v %+v", err, tl)
	}
}

// TestMCPReload: the tools follow a valid reload, and the client is told
// the list changed; a changed mcp.path applies only on restart, with a
// warning.
func TestMCPReload(t *testing.T) {
	e := newMCPEnv(t, mcpConfig)
	changed := make(chan struct{}, 8)
	cs := e.connect(t, &mcp.ClientOptions{
		ToolListChangedHandler: func(context.Context, *mcp.ToolListChangedRequest) { changed <- struct{}{} },
	})
	next := strings.Replace(mcpConfig, "mcp: { reply_machines: [review] }", "mcp: { path: /agents, reply_machines: [] }", 1) + `  - path: /extra
    mcp: true
    body: optional
    message: { machine: flags }
`
	write(t, e.path, next)
	if err := e.live.Reload(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-changed:
	case <-time.After(5 * time.Second):
		t.Fatal("no tools/list_changed after the reload")
	}
	want := []string{"extra", "flags__count___loud", "notify", "run_status"}
	if got := toolNames(listTools(t, cs)); !slices.Equal(got, want) {
		t.Errorf("tools %v, want %v", got, want)
	}
	if res := call(t, cs, "extra", map[string]any{}); res.IsError {
		t.Errorf("extra: %s", text(res))
	}
	if !strings.Contains(e.logs.String(), `"key":"mcp.path"`) {
		t.Errorf("no warning naming mcp.path:\n%s", e.logs)
	}
	// Still served at /mcp, not at /agents.
	if rec := mcpPost(t, e.live, "/agents", mcpSecret); rec.Code != http.StatusNotFound {
		t.Errorf("/agents: status %d, want 404 until a restart", rec.Code)
	}

	// A reload that changes no tool tells no one.
	for len(changed) > 0 {
		<-changed
	}
	write(t, e.path, next+"# a comment\n")
	if err := e.live.Reload(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-changed:
		t.Error("tools/list_changed for a reload that changed no tool")
	case <-time.After(300 * time.Millisecond):
	}
}

// TestMCPToolCallLogged: one record per tool call, naming the tool and
// the message id, never an argument.
func TestMCPToolCallLogged(t *testing.T) {
	e := newMCPEnv(t, mcpConfig)
	cs := e.connect(t, nil)
	call(t, cs, "notify", map[string]any{"body": "very-private-body", "idempotency_key": "private-key"})
	logs := e.logs.String()
	if !strings.Contains(logs, `"msg":"MCP tool call","tool":"notify"`) || !strings.Contains(logs, `"message_id"`) {
		t.Errorf("no tool call record:\n%s", logs)
	}
	for _, s := range []string{"very-private-body", "private-key", mcpSecret} {
		if strings.Contains(logs, s) {
			t.Errorf("%q was logged", s)
		}
	}
}

// mcpToolsConfig offers endpoints every way: a limit of its own, own
// secrets, with and without mcp: true, and read endpoints.
const mcpToolsConfig = `daemon: { enabled: false }
mcp: { reply_machines: [review] }
limits: { max_body_bytes: 8 }
endpoints:
  - path: /notify
    mcp: true
    message: { machine: notify }
  - path: /big
    mcp: true
    max_body_bytes: 200000
    message: { machine: notify }
  - path: /hidden # none is offered by default
    message: { machine: notify }
  - path: /own
    secret_env: COMFY_SECRET
    message: { machine: notify }
  - path: /own/offered
    secret_env: COMFY_SECRET
    mcp: true
    message: { machine: notify }
  - path: /leases
    mcp: true
    action: read
    read: { machine: gpu_lease, path: status/leases }
  - path: /lease/{id}
    mcp: true
    action: read
    patterns: { id: "[a-z.]+" }
    read: { machine: gpu_lease, path: "status/leases/{{id}}.json" }
  - path: /private
    action: read
    secret_env: DECREE_GO_READ_SECRET
    read: { machine: gpu_lease }
`

// TestMCPOfferedEndpoints: only mcp: true offers an endpoint, whatever its
// secret; the others still serve over HTTP. The MCP secret alone calls one
// with its own secret.
func TestMCPOfferedEndpoints(t *testing.T) {
	e := newMCPEnv(t, mcpToolsConfig)
	cs := e.connect(t, nil)
	tools := listTools(t, cs)
	if res := call(t, cs, "own_offered", map[string]any{"body": "x"}); res.IsError {
		t.Errorf("own_offered: %s", text(res))
	}
	want := []string{"big", "lease__id", "leases", "notify", "own_offered", "reply_review", "run_status"}
	if got := toolNames(tools); !slices.Equal(got, want) {
		t.Errorf("tools %v, want %v", got, want)
	}
	if a := tools["leases"].Annotations; a == nil || !a.ReadOnlyHint {
		t.Error("a read tool is not marked read-only")
	}
	if got := liveDo(t, e.live, req{path: "/hidden", bearer: secret, body: "x"}); got != http.StatusAccepted {
		t.Errorf("POST /hidden: %d, want 202", got)
	}
}

// TestMaxBodyBytesPerEndpoint: an endpoint's max_body_bytes replaces the
// global one, over HTTP and MCP; the others keep the global one.
func TestMaxBodyBytesPerEndpoint(t *testing.T) {
	e := newMCPEnv(t, mcpToolsConfig)
	cs := e.connect(t, nil)
	// Escaped, it is six times as long: the MCP request cap allows it.
	big := strings.Repeat("\x01", 200000)
	for _, c := range []struct {
		path, body string
		status     int
	}{
		{"/big", big, 202},
		{"/big", big + "x", 413},
		{"/notify", "12345678", 202},
		{"/notify", "123456789", 413},
	} {
		if got := liveDo(t, e.live, req{path: c.path, bearer: secret, body: c.body}); got != c.status {
			t.Errorf("POST %s with %d bytes: %d, want %d", c.path, len(c.body), got, c.status)
		}
		res := call(t, cs, strings.TrimPrefix(c.path, "/"), map[string]any{"body": c.body})
		if res.IsError != (c.status == 413) {
			t.Errorf("tool %s with %d bytes: error %v (%s)", c.path, len(c.body), res.IsError, text(res))
		}
	}
}

// TestMCPRead: a read tool answers what its endpoint would serve: a
// listing whose hrefs it takes, text, base64, and nothing outside.
func TestMCPRead(t *testing.T) {
	e := newMCPEnv(t, mcpToolsConfig)
	state := config.StateDir(e.proj, "gpu_lease")
	writeState(t, state, "status/leases/a.json", `{"holder":"a"}`)
	writeState(t, state, "status/leases/.hidden", "secret")
	writeState(t, state, "status/leases/old/b.bin", "\xff\x00")
	writeState(t, state, "status/leases/huge.log", strings.Repeat("x", maxReadToolBytes+1))
	writeState(t, state, "outside.json", "outside")
	cs := e.connect(t, nil)

	items, _ := structured(t, call(t, cs, "leases", nil))["items"].([]any)
	var hrefs []string
	for _, it := range items {
		hrefs = append(hrefs, it.(map[string]any)["href"].(string))
	}
	if want := []string{"a.json", "huge.log", "old/"}; !slices.Equal(hrefs, want) {
		t.Fatalf("hrefs %v, want %v", hrefs, want)
	}
	got := structured(t, call(t, cs, "leases", map[string]any{"path": "a.json"}))
	if got["text"] != `{"holder":"a"}` || got["content_type"] != "application/json" || got["path"] != "a.json" {
		t.Errorf("a.json: %v", got)
	}
	items, _ = structured(t, call(t, cs, "leases", map[string]any{"path": "old/"}))["items"].([]any)
	if len(items) != 1 || items[0].(map[string]any)["href"] != "old/b.bin" {
		t.Errorf("old/: %v", items)
	}
	got = structured(t, call(t, cs, "leases", map[string]any{"path": "old/b.bin"}))
	if _, isText := got["text"]; isText || got["base64"] != "/wA=" {
		t.Errorf("b.bin: %v", got)
	}
	if got := structured(t, call(t, cs, "lease__id", map[string]any{"id": "a"})); got["text"] != `{"holder":"a"}` {
		t.Errorf("lease a: %v", got)
	}

	missing := toolErr(t, call(t, cs, "lease__id", map[string]any{"id": "z"}), MCPCodeRefused)
	if strings.Contains(missing, "do not call again") || !strings.Contains(missing, "later") {
		t.Errorf("a missing file: %q; the machine may write it later", missing)
	}
	for tool, args := range map[string]map[string]any{
		"leases":    {"path": "../../outside.json"},
		"lease__id": {"id": ".hidden"},
	} {
		if msg := toolErr(t, call(t, cs, tool, args), MCPCodeRefused); strings.Contains(msg, "secret") {
			t.Errorf("%s %v: %s", tool, args, msg)
		}
	}
	toolErr(t, call(t, cs, "leases", map[string]any{"path": "huge.log"}), MCPCodeRefused)
	if strings.Contains(e.logs.String(), "a.json") {
		t.Error("a file name was logged")
	}
}

// TestMCPDescriptions: tools and parameters are described in the words of
// machine.yml; an entry of data without a description, as decree 0.6.3
// has none, falls back to the generic text.
func TestMCPDescriptions(t *testing.T) {
	e := newMCPEnv(t, strings.Replace(mcpConfig, "daemon:", "# x\ndaemon:", 1))
	write(t, config.MachineFile(e.proj, "flags"), strings.NewReplacer(
		"description: test machine", "description: Raise flags on the mast",
		"count: { type: int, default: 1 }", "count: { type: int, default: 1, description: How many flags to raise. }",
		"note:  { type: string, default: x }", "note: { type: string, default: x, description: Shown beside them. }",
	).Replace(flagMachine))
	if err := e.live.Reload(); err != nil {
		t.Fatal(err)
	}
	tools := listTools(t, e.connect(t, nil))
	flags := tools["flags__count___loud"]
	if !strings.HasPrefix(flags.Description, "Raise flags on the mast. Queue a message") {
		t.Errorf("description %q", flags.Description)
	}
	if d := tools["reply_review"].Description; !strings.HasPrefix(d, "test machine. Reply to a run") {
		t.Errorf("reply_review's description %q", d)
	}
	props, _ := schemaOf(t, flags)["properties"].(map[string]any)
	desc := func(p string) string { d, _ := props[p].(map[string]any)["description"].(string); return d }
	if got, want := desc("count"), "How many flags to raise. Fills {{count}} in n {{count}}: Shown beside them."; got != want {
		t.Errorf("count: %q, want %q", got, want)
	}
	if got, want := desc("loud"), "Path parameter {loud}, of type boolean."; got != want {
		t.Errorf("loud: %q, want %q", got, want)
	}
}

// TestMCPNothingOffered: with no endpoint offered, a warning at start says
// so, and run_status still answers, for a run of any machine.
func TestMCPNothingOffered(t *testing.T) {
	const warning = "no endpoint sets mcp: true"
	e := newMCPEnv(t, strings.ReplaceAll(mcpConfig, "    mcp: true\n", ""))
	e.srv.LogRoutes()
	if n := strings.Count(e.logs.String(), warning); n != 1 {
		t.Errorf("%d warnings, want 1:\n%s", n, e.logs)
	}
	cs := e.connect(t, nil)
	if got := toolNames(listTools(t, cs)); !slices.Equal(got, []string{"reply_review", "run_status"}) {
		t.Errorf("tools %v", got)
	}
	e.stub.SetStatus(t, notifyRun, `{"id":"`+notifyRun+`","machine":"notify"}`)
	res := call(t, cs, "run_status", map[string]any{"id": notifyRun})
	if res.IsError || structured(t, res)["machine"] != "notify" {
		t.Errorf("run_status: %s", text(res))
	}
	if msg := toolErr(t, call(t, cs, "run_status", map[string]any{"id": unknownRun}), MCPCodeRefused); !strings.Contains(msg, "no such run") {
		t.Errorf("an unknown run: %q", msg)
	}

	offered := newMCPEnv(t, mcpConfig)
	offered.srv.LogRoutes()
	if strings.Contains(offered.logs.String(), warning) {
		t.Error("warned though endpoints are offered")
	}
}

// TestQueuedRun: a message whose run has not started is no unknown run:
// run_status says it is queued, where, and to check again; a reply waits;
// and the resource and a status endpoint pass decree's answer on.
func TestQueuedRun(t *testing.T) {
	const queued = `{"id":"` + reviewRun + `","machine":"review","status":"queued","state":null,"events":[],"position":3,"held":false}`
	e := newMCPEnv(t, mcpConfig+`  - path: /runs/{id}
    action: status
    status: { run: "{{id}}" }
`)
	cs := e.connect(t, nil)
	e.stub.SetStatus(t, reviewRun, queued)
	res := call(t, cs, "run_status", map[string]any{"id": reviewRun})
	if res.IsError {
		t.Fatalf("run_status: %s", text(res))
	}
	if sc := structured(t, res); sc["status"] != "queued" || sc["position"] != 3.0 {
		t.Errorf("structured %v", sc)
	}
	for _, w := range []string{"position 3", "Do not queue it again", "check again later"} {
		if !strings.Contains(text(res), w) {
			t.Errorf("run_status lacks %q: %s", w, text(res))
		}
	}
	if strings.Contains(text(res), "attention") {
		t.Errorf("not held, but: %s", text(res))
	}

	toolErr(t, call(t, cs, "reply_review", map[string]any{"to": reviewRun, "event": "approve"}), MCPCodeRetryLater)
	if n := len(e.sock.Requests("reply")); n != 0 {
		t.Errorf("%d replies reached decree for a queued run", n)
	}
	r, err := cs.ReadResource(context.Background(), &mcp.ReadResourceParams{URI: RunURIPrefix + reviewRun})
	if err != nil || r.Contents[0].Text != queued {
		t.Errorf("resource: %v %+v", err, r)
	}
	if rec := e.do(t, get("/runs/"+reviewRun, secret)); rec.Code != http.StatusOK || rec.Body.String() != queued {
		t.Errorf("GET /runs: %d %s", rec.Code, rec.Body)
	}

	e.stub.SetStatus(t, reviewRun, strings.Replace(queued, `"held":false`, `"held":true`, 1))
	if got := text(call(t, cs, "run_status", map[string]any{"id": reviewRun})); !strings.Contains(got, "decree://attention/") {
		t.Errorf("held: %s", got)
	}
	if msg := toolErr(t, call(t, cs, "run_status", map[string]any{"id": unknownRun}), MCPCodeRefused); !strings.Contains(msg, "no such run; do not call again") {
		t.Errorf("unknown: %q", msg)
	}
}
