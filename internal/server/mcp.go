package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/decreesock"
	"github.com/jtmckay/decree-go/internal/runstatus"
	"github.com/jtmckay/decree-go/internal/statefs"
)

// MCP (SPEC.md §17) constants.
const (
	// MCPIdempotencyPrefix opens every idempotency_key an emit tool
	// sends: mcp:<endpoint path>:<idempotency_key>, its own namespace
	// beside http: and nats:.
	MCPIdempotencyPrefix = "mcp:"
	// RunURIPrefix opens a run's resource: decree://runs/<id>.
	RunURIPrefix = "decree://runs/"
	// AttentionURIPrefix opens an attention file's resource:
	// decree://attention/<name>.
	AttentionURIPrefix = "decree://attention/"
	// MCPCodeRetryLater is a tool error's code when the call may be
	// made again later: decree's -32001, nothing was queued (or, after
	// no answer, it may have been).
	MCPCodeRetryLater = decreesock.CodeQueueFull
	// MCPCodeRefused is a tool error's code when the call must not be
	// made again as it is: decree's -32602.
	MCPCodeRefused = decreesock.CodeInvalidParams
	// MCPSessionTimeout closes a session that made no request for this
	// long.
	MCPSessionTimeout = time.Hour
	// maxAttentionBytes bounds an attention file served as a resource.
	maxAttentionBytes = 1 << 20
	// mcpVersion is the version the MCP server reports.
	mcpVersion = "1.0.0"
)

// runIDRE is a run id, the only `to` a reply tool takes (decree's
// status, which checks the run's machine, takes no wait id).
var runIDRE = regexp.MustCompile(`^[0-9]{8}T[0-9]{6}\.[0-9]{6}Z-[0-9a-f]{6}$`)

// runIDParamRE is the id a run_status call or a run's resource takes: a
// status endpoint's default pattern.
var runIDParamRE = regexp.MustCompile(`^(?:` + config.RunIDPattern + `)$`)

// mcpMaxRequestBytes bounds one HTTP request to the MCP endpoint: a body
// of the largest max_body_bytes a tool takes, each byte escaped in JSON as \u00XX at worst, and the
// rest of the message.
func mcpMaxRequestBytes(maxBody int64) int64 {
	return 6*maxBody + 64<<10
}

// MCP is decree-go's Model Context Protocol server (SPEC.md §17). It
// outlives reloads, as its sessions do: each reload hands it the tools of
// the new config, and a client is told when the list changed.
type MCP struct {
	srv      *mcp.Server
	handler  http.Handler
	sockPath string

	state atomic.Pointer[mcpState]

	// mu guards tools: each registered tool's kind and definition, so a
	// reload replaces only what changed.
	mu    sync.Mutex
	tools map[string][]byte

	// cursor is the event stream's position.
	cmu    sync.Mutex
	cursor string
}

// mcpState is what the tools of one config call.
type mcpState struct {
	s       *Server
	emits   map[string]*mcpEmit
	reads   map[string]*mcpRead
	replies map[string]*mcpReply
}

// mcpEmit is the tool of one HTTP emit endpoint.
type mcpEmit struct {
	tool   *mcp.Tool
	e      *endpoint
	schema *jsonschema.Schema
}

// mcpReply is the tool reply_<machine>.
type mcpReply struct {
	tool    *mcp.Tool
	machine string
	schema  *jsonschema.Schema
}

// runStatusSchema is run_status's input.
var runStatusSchema = map[string]any{
	"type":                 "object",
	"additionalProperties": false,
	"required":             []any{"id"},
	"properties": map[string]any{
		"id": map[string]any{
			"type":        "string",
			"description": "The run id, such as 20261205T060511.812166Z-611573.",
			"pattern":     "^(?:" + config.RunIDPattern + ")$",
		},
	},
}

var runStatusCompiled = mustCompile(runStatusSchema)

func mustCompile(doc map[string]any) *jsonschema.Schema {
	s, err := compileSchema(doc)
	if err != nil {
		panic(err) // a constant schema: a bug, found by any test
	}
	return s
}

// NewMCP builds the MCP server of the project. sockPath is decree's
// socket, which Run follows the run events on, on a connection of its
// own.
func NewMCP(sockPath string) *MCP {
	m := &MCP{sockPath: sockPath, tools: map[string][]byte{}}
	m.srv = mcp.NewServer(&mcp.Implementation{Name: "decree-go", Version: mcpVersion}, &mcp.ServerOptions{
		// The SDK's own records name resource URIs, which hold run ids:
		// decree-go logs its own (SPEC.md §9).
		Logger:             slog.New(slog.DiscardHandler),
		SubscribeHandler:   m.subscribe,
		UnsubscribeHandler: func(context.Context, *mcp.UnsubscribeRequest) error { return nil },
		Capabilities: &mcp.ServerCapabilities{
			Tools:     &mcp.ToolCapabilities{ListChanged: true},
			Resources: &mcp.ResourceCapabilities{Subscribe: true},
		},
		Instructions: "decree runs the work. Start it with an emit tool, which answers a run id; " +
			"follow it by subscribing to decree://runs/<id>, or with run_status; " +
			"what waits for a person is under decree://attention/.",
	})
	m.srv.AddTool(&mcp.Tool{
		Name:        config.MCPRunStatusTool,
		Description: "One run's status: what `decree status <id> --format json` prints, its derived status and its events; for a message whose run has not started, status queued and its position. Read-only.",
		InputSchema: runStatusSchema,
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, m.callRunStatus)
	m.srv.AddResourceTemplate(&mcp.ResourceTemplate{
		Name:        "run",
		Title:       "A run's status",
		Description: "One run's status, what `decree status <id> --format json` prints. Subscribe to hear of each event of the run.",
		URITemplate: RunURIPrefix + "{id}",
		MIMEType:    "application/json",
	}, m.readRun)
	m.srv.AddResourceTemplate(&mcp.ResourceTemplate{
		Name:        "attention",
		Title:       "What waits for a person",
		Description: "A file of .decree/attention/: a run that failed, was interrupted or waits for a reply, and the question it asks. Read-only.",
		URITemplate: AttentionURIPrefix + "{name}",
		MIMEType:    "text/markdown",
	}, m.readAttention)
	m.srv.AddReceivingMiddleware(m.listAttention)
	m.handler = mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return m.srv }, &mcp.StreamableHTTPOptions{
		// The bearer secret guards the endpoint, which a TLS proxy
		// fronts with its own Host: the SDK's localhost check would
		// refuse every proxied request.
		DisableLocalhostProtection: true,
		// serveMCP caps the request body, as max_body_bytes changes on
		// reload.
		MaxRequestBodyBytes: -1,
		SessionTimeout:      MCPSessionTimeout,
	})
	return m
}

// newMCPState builds the tools of c for s: one per endpoint offered over
// MCP and one per reply machine.
func newMCPState(c *config.Config, s *Server) (*mcpState, error) {
	st := &mcpState{s: s, emits: map[string]*mcpEmit{}, reads: map[string]*mcpRead{}, replies: map[string]*mcpReply{}}
	byRoute := map[string]*endpoint{}
	for _, e := range s.endpoints {
		byRoute[e.route] = e
	}
	for _, ce := range c.MCPEndpoints() {
		e := byRoute[ce.Path]
		if e == nil {
			return nil, fmt.Errorf("mcp: endpoint %s is not served", ce.Path)
		}
		name := config.MCPToolName(ce.Path)
		doc := emitSchema(e)
		if e.action == config.ActionRead {
			doc = readSchema(e)
		}
		sch, err := compileSchema(doc)
		if err != nil {
			return nil, fmt.Errorf("mcp: tool %s: %w", name, err)
		}
		if e.action == config.ActionRead {
			st.reads[name] = &mcpRead{
				e:      e,
				schema: sch,
				tool: &mcp.Tool{
					Name:        name,
					Description: readToolDescription(e),
					InputSchema: doc,
					Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
				},
			}
			continue
		}
		st.emits[name] = &mcpEmit{
			e:      e,
			schema: sch,
			tool: &mcp.Tool{
				Name: name,
				Description: withMachineDescription(fmt.Sprintf("Queue a message for decree's machine %s, as POST %s does, and answer its run id. "+
					"A call that times out may have queued the message: call again with the same idempotency_key, and it is queued once.", e.machine, e.route), e),
				InputSchema: doc,
			},
		}
	}
	for _, machine := range c.MCP.ReplyMachines {
		name := config.MCPReplyToolName(machine)
		// Validation read it already, but for a removed mcp: block, which
		// serves until a restart (servedMCP): its machine may be gone, and
		// only the description is lost.
		var does string
		if md, err := config.LoadMachine(c.ProjectDir, machine); err == nil {
			does = md.Description
		}
		doc := replySchema()
		sch, err := compileSchema(doc)
		if err != nil {
			return nil, fmt.Errorf("mcp: tool %s: %w", name, err)
		}
		st.replies[name] = &mcpReply{
			machine: machine,
			schema:  sch,
			tool: &mcp.Tool{
				Name: name,
				Description: describe(does, fmt.Sprintf("Reply to a run of decree's machine %s waiting in a reply state, such as for an approval: "+
					"it takes the event, with the note. Only runs of %s are answered.", machine, machine)),
				InputSchema: doc,
			},
		}
	}
	return st, nil
}

// describe is a tool's description: what the machine does, in the words of
// its machine.yml, then how the tool works.
func describe(machine, tool string) string {
	if machine == "" {
		return tool
	}
	if !strings.ContainsAny(machine[len(machine)-1:], ".!?") {
		machine += "."
	}
	return machine + " " + tool
}

// withMachineDescription is describe for the machine of e.
func withMachineDescription(tool string, e *endpoint) string {
	return describe(e.machineDescription, tool)
}

// paramDescription describes path parameter name: by the description of
// each entry of the machine's data it fills, when it has one.
func (e *endpoint) paramDescription(name string) string {
	placeholder := "{{" + name + "}}"
	var parts []string
	for _, p := range e.message {
		desc := strings.TrimSpace(e.data[p.key].Description)
		if !p.template || desc == "" || !strings.Contains(p.text, placeholder) {
			continue
		}
		if p.text != placeholder {
			// Only a part of the entry's value: say which one, and how.
			desc = fmt.Sprintf("Fills %s in %s: %s", placeholder, p.text, desc)
		}
		parts = append(parts, desc)
	}
	return strings.Join(parts, " ")
}

// emitSchema is an emit tool's input: one property per path parameter,
// typed from the machine's data when it is a param's whole value, else a
// string with the parameter's pattern; body, by the endpoint's body rule;
// and idempotency_key.
func emitSchema(e *endpoint) map[string]any {
	props := map[string]any{}
	required := []any{}
	for _, p := range e.params {
		desc := e.paramDescription(p.name)
		if typ := e.paramJSONType(p.name); typ != "string" {
			if desc == "" {
				desc = fmt.Sprintf("Path parameter {%s}, of type %s.", p.name, typ)
			}
			props[p.name] = map[string]any{
				"type":        typ,
				"description": desc,
			}
		} else {
			if desc == "" {
				desc = fmt.Sprintf("Path parameter {%s}.", p.name)
			}
			props[p.name] = map[string]any{
				"type":        "string",
				"description": desc,
				"pattern":     p.re.String(),
				"maxLength":   MaxParamBytes,
			}
		}
		required = append(required, p.name)
	}
	switch e.body {
	case config.BodyRequired:
		props["body"] = map[string]any{"type": "string", "description": "The message body, opaque text; required."}
		required = append(required, "body")
	case config.BodyOptional:
		props["body"] = map[string]any{"type": "string", "description": "The message body, opaque text; optional."}
	}
	if n := maxIdempotencyKey - len(MCPIdempotencyPrefix) - len(e.route) - 1; n >= 1 {
		props["idempotency_key"] = map[string]any{
			"type":        "string",
			"description": "Makes the call idempotent for 24 hours: a repeat queues nothing and answers the first run id.",
			"pattern":     "^[ -~]+$",
			"minLength":   1,
			"maxLength":   n,
		}
	}
	return map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"properties":           props,
		"required":             required,
	}
}

// paramJSONType is the JSON type of path parameter name in an emit tool:
// integer, number or boolean when every param that is the placeholder
// alone ("{{name}}") has that type in the machine's data, else string.
func (e *endpoint) paramJSONType(name string) string {
	whole := "{{" + name + "}}"
	typ := ""
	for _, p := range e.message {
		if !p.template || p.text != whole {
			continue
		}
		var t string
		switch e.data[p.key].Type {
		case "int":
			t = "integer"
		case "number":
			t = "number"
		case "bool":
			t = "boolean"
		default:
			return "string"
		}
		if typ != "" && typ != t {
			return "string"
		}
		typ = t
	}
	if typ == "" {
		return "string"
	}
	return typ
}

// replySchema is a reply tool's input.
func replySchema() map[string]any {
	return map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"required":             []any{"to", "event"},
		"properties": map[string]any{
			"to": map[string]any{
				"type":        "string",
				"description": "The run id of the waiting run, such as 20261205T060511.812166Z-611573; its current wait is answered.",
				"pattern":     runIDRE.String(),
			},
			"event": map[string]any{"type": "string", "minLength": 1, "description": "The event the run takes: one of the options it waits for."},
			"note":  map[string]any{"type": "string", "description": "A note with the reply."},
		},
	}
}

// compileSchema compiles a tool's input schema, which validates each
// call's arguments.
func compileSchema(doc map[string]any) (*jsonschema.Schema, error) {
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("encode the schema: %w", err)
	}
	v, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("decode the schema: %w", err)
	}
	c := jsonschema.NewCompiler()
	const loc = "mem:///tool.json"
	if err := c.AddResource(loc, v); err != nil {
		return nil, fmt.Errorf("add the schema: %w", err)
	}
	s, err := c.Compile(loc)
	if err != nil {
		return nil, fmt.Errorf("compile the schema: %w", err)
	}
	return s, nil
}

// logger is the current Server's: it receives the tool call records and
// the event stream's changes.
func (m *MCP) logger() *slog.Logger {
	if st := m.state.Load(); st != nil && st.s.Logger != nil {
		return st.s.Logger
	}
	return slog.Default()
}

// activate makes st the tools' state, and registers the tools that
// changed, so a session is told the list changed only when it did.
func (m *MCP) activate(st *mcpState) {
	m.state.Store(st)
	m.mu.Lock()
	defer m.mu.Unlock()
	want := map[string][]byte{}
	tools := map[string]*mcp.Tool{}
	handlers := map[string]mcp.ToolHandler{}
	for name, t := range st.emits {
		tools[name], handlers[name] = t.tool, m.callEmit
	}
	for name, t := range st.reads {
		tools[name], handlers[name] = t.tool, m.callRead
	}
	for name, t := range st.replies {
		tools[name], handlers[name] = t.tool, m.callReply
	}
	for name, t := range tools {
		b, err := json.Marshal(t)
		if err != nil {
			b = nil // registered again: it cannot be compared
		}
		kind := "emit:"
		if _, ok := st.replies[name]; ok {
			kind = "reply:"
		} else if _, ok := st.reads[name]; ok {
			kind = "read:"
		}
		want[name] = append([]byte(kind), b...)
	}
	var gone []string
	for name := range m.tools {
		if _, ok := want[name]; !ok {
			gone = append(gone, name)
		}
	}
	if len(gone) > 0 {
		sort.Strings(gone)
		m.srv.RemoveTools(gone...)
		for _, name := range gone {
			delete(m.tools, name)
		}
	}
	names := make([]string, 0, len(want))
	for name := range want {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if bytes.Equal(m.tools[name], want[name]) {
			continue
		}
		m.srv.AddTool(tools[name], handlers[name])
		m.tools[name] = want[name]
	}
}

// ServeHTTP serves the Streamable HTTP transport; serveMCP has
// authenticated the request and spent its budget.
func (m *MCP) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.handler.ServeHTTP(w, r)
}

// serveMCP is SPEC.md §4 steps 2 and 3 for the MCP endpoint, then the
// transport: the bearer secret (a 401 spends from the failure budget),
// then rate_max.
func (s *Server) serveMCP(w http.ResponseWriter, r *http.Request) {
	if !authorized(r, s.mcpSecret) {
		s.reject(w, http.StatusUnauthorized, "unauthorized", func(h http.Header) {
			h.Set("WWW-Authenticate", "Bearer")
		})
		return
	}
	if ok, retry := s.budgets.all.take(s.budgets.now()); !ok {
		tooManyRequests(w, retry)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, mcpMaxRequestBytes(s.mcpMaxBody))
	s.opts.MCP.ServeHTTP(w, r)
}

// toolError is a tool's error result: its text says what to do, and its
// structured content carries the code, -32001 (retry later) or -32602
// (do not retry as sent).
func toolError(code int, msg string) *mcp.CallToolResult {
	return &mcp.CallToolResult{
		IsError: true,
		Content: []mcp.Content{&mcp.TextContent{Text: msg}},
		StructuredContent: map[string]any{
			"error": msg,
			"code":  code,
			"retry": code == MCPCodeRetryLater,
		},
	}
}

// refused is a tool error not to retry as sent.
func refused(msg string) *mcp.CallToolResult {
	return toolError(MCPCodeRefused, msg+"; do not call again with the same arguments")
}

// retryLater is a tool error to retry later. msg says so already.
func retryLater(msg string) *mcp.CallToolResult {
	return toolError(MCPCodeRetryLater, msg)
}

// toolResult is a tool's result: v as JSON text and as structured
// content.
func toolResult(v any) (*mcp.CallToolResult, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("encode the result: %w", err)
	}
	return &mcp.CallToolResult{
		Content:           []mcp.Content{&mcp.TextContent{Text: string(b)}},
		StructuredContent: json.RawMessage(b),
	}, nil
}

// arguments decodes a call's arguments, numbers as json.Number so an
// integer keeps its digits, and validates them against the tool's input
// schema. A failure is a refusal, before anything reaches decree.
func arguments(raw json.RawMessage, sch *jsonschema.Schema) (map[string]any, *mcp.CallToolResult) {
	var v any = map[string]any{}
	if t := bytes.TrimSpace(raw); len(t) > 0 && !bytes.Equal(t, []byte("null")) {
		d, err := jsonschema.UnmarshalJSON(bytes.NewReader(t))
		if err != nil {
			return nil, refused("the arguments are not JSON")
		}
		v = d
	}
	args, ok := v.(map[string]any)
	if !ok {
		return nil, refused("the arguments must be an object")
	}
	if err := sch.Validate(args); err != nil {
		var ve *jsonschema.ValidationError
		msg := err.Error()
		if errors.As(err, &ve) {
			msg = strings.ReplaceAll(ve.Error(), "\n", " ")
		}
		return nil, refused("invalid arguments: " + msg)
	}
	return args, nil
}

// argText is a validated path parameter's text, as it is substituted: a
// string as given, a number in its JSON form, a boolean as true or false.
func argText(v any) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, true
	case json.Number:
		return x.String(), true
	case bool:
		return strconv.FormatBool(x), true
	}
	return "", false
}

// argValues are a call's path parameters as text, or why one is refused,
// never repeating its value.
func (e *endpoint) argValues(args map[string]any) (map[string]string, string) {
	values := make(map[string]string, len(e.params))
	for _, p := range e.params {
		text, ok := argText(args[p.name])
		if !ok {
			return nil, fmt.Sprintf("parameter %s is missing", p.name)
		}
		if len(text) > MaxParamBytes {
			return nil, fmt.Sprintf("parameter %s is longer than %d bytes", p.name, MaxParamBytes)
		}
		if !p.re.MatchString(text) {
			return nil, fmt.Sprintf("parameter %s does not match its pattern", p.name)
		}
		values[p.name] = text
	}
	return values, ""
}

// logCall writes the one record of a tool call: the tool, its outcome and
// the message id, never an argument (SPEC.md §9).
func (m *MCP) logCall(tool string, start time.Time, res *mcp.CallToolResult, id string) {
	attrs := []any{"tool", tool, "duration_ms", time.Since(start).Milliseconds()}
	if res != nil && res.IsError {
		if sc, ok := res.StructuredContent.(map[string]any); ok {
			attrs = append(attrs, "code", sc["code"])
		}
	} else {
		attrs = append(attrs, "code", 0)
	}
	if id != "" {
		attrs = append(attrs, "message_id", id)
	}
	m.logger().Info("MCP tool call", attrs...)
}

// callEmit is an emit tool: the call's arguments become the endpoint's
// path parameters, body and Idempotency-Key, and the message is queued as
// for HTTP, through the same credit gate.
func (m *MCP) callEmit(ctx context.Context, req *mcp.CallToolRequest) (res *mcp.CallToolResult, err error) {
	start := time.Now()
	name := req.Params.Name
	var id string
	defer func() { m.logCall(name, start, res, id) }()
	st := m.state.Load()
	t := st.emits[name]
	if t == nil {
		return refused("no tool " + name), nil
	}
	s, e := st.s, t.e
	args, bad := arguments(req.Params.Arguments, t.schema)
	if bad != nil {
		return bad, nil
	}
	values, msg := e.argValues(args)
	if msg != "" {
		return refused(msg), nil
	}
	params, msg := e.messageParams(values)
	if msg != "" {
		return refused(msg), nil
	}
	body, _ := args["body"].(string)
	switch {
	case int64(len(body)) > e.maxBody:
		return refused(fmt.Sprintf("the body is larger than %d bytes", e.maxBody)), nil
	case e.body == config.BodyRequired && strings.TrimSpace(body) == "":
		return refused("a body is required"), nil
	case !utf8.ValidString(body):
		return refused(notUTF8), nil
	}
	if body != "" && !strings.HasSuffix(body, "\n") {
		body += "\n"
	}
	p := decreesock.EmitParams{Machine: e.machine, Params: params, Body: body}
	if key, ok := args["idempotency_key"].(string); ok {
		if !validIdempotencyKey(key, MCPIdempotencyPrefix, e.route) {
			return refused(idempotencyBadMCP), nil
		}
		p.IdempotencyKey = MCPIdempotencyPrefix + e.route + ":" + key
	}
	if req.Extra != nil && req.Extra.Header != nil {
		p.Traceparent, p.Tracestate = traceContext(req.Extra.Header)
	}
	// As for HTTP, a call once sent is not cut short by the client.
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.EmitTimeout)
	defer cancel()
	out, err := s.sock().Emit(cctx, p)
	if err != nil {
		return m.socketFailed(s, name, e.machine, "emit", err, queueFailed, noAnswerEmit), nil
	}
	id = out.ID
	return toolResult(map[string]string{"id": out.ID, "machine": e.machine})
}

// Messages of the MCP tools' errors.
const (
	idempotencyBadMCP = "idempotency_key must be 1 to 255 printable ASCII characters, its prefix included"
	noAnswerEmit      = "decree did not answer in time; the message may have been queued: call again with the same idempotency_key, and it is queued once"
	noAnswerReply     = "decree did not answer in time; the reply may have been taken: check the run before you reply again"
	checkFailed       = "could not check the run; try again later"
)

// socketFailed is the tool error of a refused or failed socket call, by
// its code as for HTTP (SPEC.md §4 step 7): -32602 is a refusal with
// decree's message; a full queue, an empty gate, -32603, no connection
// and no answer are retried later.
func (m *MCP) socketFailed(s *Server, tool, machine, method string, err error, failed, noAnswer string) *mcp.CallToolResult {
	var re *decreesock.RPCError
	isRPC := errors.As(err, &re)
	attrs := []any{"route", s.mcpRoute, "tool", tool, "method", method, "error", err.Error()}
	if machine != "" {
		attrs = append(attrs, "machine", machine)
	}
	switch {
	case isRPC && re.Code == decreesock.CodeInvalidParams:
		return refused(re.Text())
	case isRPC && re.Code == decreesock.CodeQueueFull, errors.Is(err, decreesock.ErrNoCredits):
		m.logger().Warn("queue full", attrs...)
		return retryLater(queueFull)
	case errors.Is(err, decreesock.ErrNotConnected):
		m.logger().Error("decree's socket is not connected", attrs...)
		return retryLater(notConnected)
	case errors.Is(err, decreesock.ErrTimeout):
		m.logger().Error("decree's socket did not answer in time", attrs...)
		return retryLater(noAnswer)
	default:
		m.logger().Error("decree's socket call failed", attrs...)
		return retryLater(failed)
	}
}

// callRunStatus is run_status: one run's status, as a status endpoint
// answers it.
func (m *MCP) callRunStatus(ctx context.Context, req *mcp.CallToolRequest) (res *mcp.CallToolResult, err error) {
	start := time.Now()
	defer func() { m.logCall(config.MCPRunStatusTool, start, res, "") }()
	st := m.state.Load()
	if st == nil {
		return retryLater(statusFailed + "; try again later"), nil
	}
	args, bad := arguments(req.Params.Arguments, runStatusCompiled)
	if bad != nil {
		return bad, nil
	}
	id, _ := args["id"].(string)
	out, err := st.s.runStatus(ctx, id)
	switch {
	case errors.Is(err, runstatus.ErrNotFound):
		return refused("no such run"), nil
	case err != nil:
		m.logger().Error("status failed", "route", st.s.mcpRoute, "tool", config.MCPRunStatusTool, "reason", err.Error())
		return retryLater(statusFailed + "; try again later"), nil
	}
	res = &mcp.CallToolResult{
		Content:           []mcp.Content{&mcp.TextContent{Text: string(out)}},
		StructuredContent: json.RawMessage(out),
	}
	if q, ok := runstatus.QueuedOf(out); ok {
		res.Content = append(res.Content, &mcp.TextContent{Text: queuedText(q)})
	}
	return res, nil
}

// queuedText tells a model that its message waits, so that it neither
// takes it for lost nor queues it again.
func queuedText(q runstatus.Queued) string {
	s := fmt.Sprintf("Queued at position %d among its machine's messages (1 runs next). It has not started yet", q.Position)
	if q.Held {
		s += ", and will not until a person deals with what holds its machine: see decree://attention/"
	}
	return s + ". Do not queue it again; check again later with the same id."
}

// runStatus is `decree status --format json -- <id>`'s output.
func (s *Server) runStatus(ctx context.Context, id string) ([]byte, error) {
	run := runstatus.Runner{Decree: s.decree, ProjectDir: s.projectDir, Timeout: s.StatusTimeout}
	return run.Status(ctx, id)
}

// callReply is reply_<machine>: it replies to a run of that machine only,
// checked with `decree status` before anything reaches the socket.
func (m *MCP) callReply(ctx context.Context, req *mcp.CallToolRequest) (res *mcp.CallToolResult, err error) {
	start := time.Now()
	name := req.Params.Name
	var id string
	defer func() { m.logCall(name, start, res, id) }()
	st := m.state.Load()
	t := st.replies[name]
	if t == nil {
		return refused("no tool " + name), nil
	}
	s := st.s
	args, bad := arguments(req.Params.Arguments, t.schema)
	if bad != nil {
		return bad, nil
	}
	to, _ := args["to"].(string)
	event, _ := args["event"].(string)
	note, hasNote := args["note"].(string)
	if int64(len(note)) > s.maxBody {
		return refused(fmt.Sprintf("the note is larger than %d bytes", s.maxBody)), nil
	}

	// The same text for a run that is not there and a run of another
	// machine: one tool tells nothing of another machine's runs.
	notOurs := fmt.Sprintf("%s is not a run of machine %s", to, t.machine)
	out, err := s.runStatus(ctx, to)
	switch {
	case errors.Is(err, runstatus.ErrNotFound):
		return refused(notOurs), nil
	case err != nil:
		m.logger().Error("status failed", "route", s.mcpRoute, "tool", name, "reason", err.Error())
		return retryLater(checkFailed), nil
	}
	var run struct {
		Machine string `json:"machine"`
	}
	if err := json.Unmarshal(out, &run); err != nil {
		m.logger().Error("status failed", "route", s.mcpRoute, "tool", name, "reason", "decree status: not a run's status: "+err.Error())
		return retryLater(checkFailed), nil
	}
	if run.Machine != t.machine {
		return refused(notOurs), nil
	}
	if q, ok := runstatus.QueuedOf(out); ok {
		return retryLater("nothing was sent: the run does not wait for a reply yet. " + queuedText(q)), nil
	}

	p := decreesock.ReplyParams{To: to, Event: event}
	if hasNote && note != "" {
		p.Note = &note
	}
	if req.Extra != nil && req.Extra.Header != nil {
		p.Traceparent, p.Tracestate = traceContext(req.Extra.Header)
	}
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.EmitTimeout)
	defer cancel()
	r, err := s.sock().Reply(cctx, p)
	if err != nil {
		return m.socketFailed(s, name, "", "reply", err, replyFailed, noAnswerReply), nil
	}
	id = r.ID
	return toolResult(map[string]string{"id": r.ID, "to": to, "event": event})
}

// subscribe accepts a subscription to a run's resource only: the run's
// events update it.
func (m *MCP) subscribe(_ context.Context, req *mcp.SubscribeRequest) error {
	if id, ok := strings.CutPrefix(req.Params.URI, RunURIPrefix); ok && runIDParamRE.MatchString(id) {
		return nil
	}
	return &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "only a run's resource, decree://runs/<id>, can be subscribed to"}
}

// readRun is a run's resource: its status, as run_status answers it.
func (m *MCP) readRun(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
	uri := req.Params.URI
	id, _ := strings.CutPrefix(uri, RunURIPrefix)
	st := m.state.Load()
	if st == nil || !runIDParamRE.MatchString(id) {
		return nil, mcp.ResourceNotFoundError(uri)
	}
	out, err := st.s.runStatus(ctx, id)
	switch {
	case errors.Is(err, runstatus.ErrNotFound):
		return nil, mcp.ResourceNotFoundError(uri)
	case err != nil:
		m.logger().Error("status failed", "route", st.s.mcpRoute, "resource", "run", "reason", err.Error())
		return nil, errors.New(statusFailed)
	}
	return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: uri, MIMEType: "application/json", Text: string(out)}}}, nil
}

// attentionDir is the project's .decree/attention/ folder.
func (st *mcpState) attentionDir() string {
	return filepath.Join(st.s.projectDir, ".decree", "attention")
}

// attentionFile resolves name in .decree/attention/: a regular file
// directly in it, after symlinks, named as a read endpoint's segment is,
// and not a dotfile.
func (st *mcpState) attentionFile(name string) (string, os.FileInfo, bool) {
	if !config.ValidSegment(name) {
		return "", nil, false
	}
	root, err := filepath.EvalSymlinks(st.attentionDir())
	if err != nil {
		return "", nil, false
	}
	path, fi, ok := statefs.Contained(root, filepath.Join(root, name))
	if !ok || !fi.Mode().IsRegular() {
		return "", nil, false
	}
	return path, fi, true
}

// readAttention is an attention file's resource, read-only.
func (m *MCP) readAttention(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
	uri := req.Params.URI
	name, _ := strings.CutPrefix(uri, AttentionURIPrefix)
	st := m.state.Load()
	if st == nil {
		return nil, mcp.ResourceNotFoundError(uri)
	}
	path, fi, ok := st.attentionFile(name)
	if !ok {
		return nil, mcp.ResourceNotFoundError(uri)
	}
	if fi.Size() > maxAttentionBytes {
		return nil, fmt.Errorf("the file is larger than %d bytes", maxAttentionBytes)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		m.logger().Error("cannot read an attention file", "route", st.s.mcpRoute, "error", err.Error())
		return nil, errors.New("could not read the file")
	}
	return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: uri, MIMEType: statefs.ContentType(name), Text: string(b)}}}, nil
}

// attentionResources lists .decree/attention/'s files, by name.
func (st *mcpState) attentionResources() []*mcp.Resource {
	des, err := os.ReadDir(st.attentionDir())
	if err != nil {
		return nil
	}
	var out []*mcp.Resource
	for _, de := range des {
		_, fi, ok := st.attentionFile(de.Name())
		if !ok {
			continue
		}
		out = append(out, &mcp.Resource{
			URI:         AttentionURIPrefix + de.Name(),
			Name:        de.Name(),
			Description: "What waits for a person in .decree/attention/, and the question it asks.",
			MIMEType:    statefs.ContentType(de.Name()),
			Size:        fi.Size(),
		})
	}
	return out
}

// listAttention adds the files of .decree/attention/ to resources/list:
// they come and go as runs need a person.
func (m *MCP) listAttention(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		res, err := next(ctx, method, req)
		if err != nil || method != "resources/list" {
			return res, err
		}
		lr, ok := res.(*mcp.ListResourcesResult)
		if !ok || lr.NextCursor != "" {
			return res, err
		}
		if st := m.state.Load(); st != nil {
			lr.Resources = append(lr.Resources, st.attentionResources()...)
		}
		return lr, nil
	}
}

// validIdempotencyKey reports whether key is 1 to 255 printable ASCII
// characters (space to ~) that fit decree's limit with prefix and route.
func validIdempotencyKey(key, prefix, route string) bool {
	if key == "" || len(prefix)+len(route)+1+len(key) > maxIdempotencyKey {
		return false
	}
	for i := 0; i < len(key); i++ {
		if key[i] < ' ' || key[i] > '~' {
			return false
		}
	}
	return true
}
