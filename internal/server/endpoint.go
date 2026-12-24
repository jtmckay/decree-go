package server

import (
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/jtmckay/decree-go/internal/config"
)

// MaxParamBytes is the longest accepted path parameter, after decoding
// (SPEC.md §4 step 4).
const MaxParamBytes = 200

// endpoint is one configured endpoint, ready to serve.
type endpoint struct {
	// route is the configured path, the only form of it that is logged.
	route  string
	secret []byte
	params []pathParam
	body   string
	// maxBody is the largest body it takes, in bytes.
	maxBody int64
	// action is config.ActionEmit, config.ActionReply or
	// config.ActionRead.
	action string
	// machine and message are what an emit endpoint queues; data are the
	// entries of the machine's data, whose types each param is converted to.
	machine string
	message []messageParam
	data    map[string]config.DataSpec
	// machineDescription is what the machine.yml of an emit or read
	// endpoint's machine says it does, for its MCP tool.
	machineDescription string
	// to and event are what a reply endpoint replies, each possibly
	// holding placeholders.
	to, event string
	// machine, stateDir and readPath are what a read endpoint serves:
	// readPath, possibly holding placeholders, under stateDir, the
	// machine's state/ folder.
	stateDir, readPath string
	// run is the run id a status endpoint reports, possibly holding
	// placeholders.
	run string
}

type pathParam struct {
	name string
	re   *regexp.Regexp
}

type messageParam struct {
	key, text string
	// template is whether text holds placeholders.
	template bool
}

func newEndpoint(c *config.Config, ce config.Endpoint) (*endpoint, error) {
	env := ce.EffectiveSecretEnv(c)
	secret := os.Getenv(env)
	if len(secret) < config.MinSecretLen {
		return nil, fmt.Errorf("secret %s is not set or shorter than %d characters", env, config.MinSecretLen)
	}
	e := &endpoint{
		route:   ce.Path,
		secret:  []byte(secret),
		body:    ce.Body,
		maxBody: ce.BodyLimit(c),
		action:  ce.Action,
	}
	for _, name := range config.PathParams(ce.Path) {
		re, err := regexp.Compile(`^(?:` + ce.ParamPattern(name) + `)$`)
		if err != nil {
			return nil, fmt.Errorf("pattern of %s: %w", name, err)
		}
		e.params = append(e.params, pathParam{name: name, re: re})
	}
	switch ce.Action {
	case config.ActionStatus:
		if ce.Status == nil {
			return nil, errors.New("action: status without status")
		}
		e.run = ce.Status.Run
		return e, nil
	case config.ActionRead:
		if ce.Read == nil {
			return nil, errors.New("action: read without read")
		}
		e.machine = ce.Read.Machine
		md, err := config.LoadMachine(c.ProjectDir, e.machine)
		if err != nil {
			return nil, err
		}
		e.machineDescription = md.Description
		e.stateDir = config.StateDir(c.ProjectDir, ce.Read.Machine)
		e.readPath = ce.Read.Path
		return e, nil
	case config.ActionReply:
		if ce.Reply == nil {
			return nil, errors.New("action: reply without reply")
		}
		e.to, e.event = ce.Reply.To, ce.Reply.Event
		return e, nil
	case config.ActionEmit:
		if ce.Message == nil {
			return nil, errors.New("action: emit without message")
		}
	default:
		return nil, fmt.Errorf("unknown action %q", ce.Action)
	}
	e.machine = ce.Message.Machine
	md, err := config.LoadMachine(c.ProjectDir, e.machine)
	if err != nil {
		return nil, err
	}
	e.data, e.machineDescription = md.Data, md.Description
	for _, p := range ce.Message.Params {
		text, template, err := config.ParamText(p.Value)
		if err != nil {
			return nil, fmt.Errorf("params.%s: %w", p.Key, err)
		}
		e.message = append(e.message, messageParam{key: p.Key, text: text, template: template})
	}
	return e, nil
}

// serveEndpoint is SPEC.md §4 steps 2–7 for a routed request.
func (s *Server) serveEndpoint(w http.ResponseWriter, r *http.Request, e *endpoint) {
	if !authorized(r, e.secret) {
		s.reject(w, http.StatusUnauthorized, "unauthorized", func(h http.Header) {
			h.Set("WWW-Authenticate", "Bearer")
		})
		return
	}
	// Only now, authenticated, does the request spend from rate_max; a 400
	// below is the caller's bug, not an attack (SPEC.md §6).
	if ok, retry := s.budgets.all.take(s.budgets.now()); !ok {
		tooManyRequests(w, retry)
		return
	}

	values, msg := e.pathValues(r)
	if msg != "" {
		writeError(w, http.StatusBadRequest, msg)
		return
	}
	if e.action == config.ActionRead {
		s.serveRead(w, r, e, values)
		return
	}
	if e.action == config.ActionStatus {
		s.serveStatus(w, r, e, values)
		return
	}

	body, status, msg := s.readBody(w, r, e)
	if status != 0 {
		writeError(w, status, msg)
		return
	}
	if !utf8.Valid(body) {
		// decree's socket carries text: a body is never altered to fit.
		writeError(w, http.StatusBadRequest, notUTF8)
		return
	}
	if e.action == config.ActionReply {
		s.reply(w, r, e, values, body)
		return
	}

	params, msg := e.messageParams(values)
	if msg != "" {
		writeError(w, http.StatusBadRequest, msg)
		return
	}
	key, ok := idempotencyKey(r.Header, e.route)
	if !ok {
		writeError(w, http.StatusBadRequest, idempotencyBad)
		return
	}
	if key != "" {
		w.Header().Set("Idempotency-Key", key)
	}
	// The message body gets a trailing newline if it lacks one. It is sent
	// as the body, never read as frontmatter.
	if len(body) > 0 && body[len(body)-1] != '\n' {
		body = append(body, '\n')
	}
	s.emit(w, r, e, params, body, key)
}

// messageParams are the message's params, each with its placeholders
// substituted and converted to the type the machine's data gives it, as
// `decree emit --param` converts it (SPEC.md §4 step 6). A value that does
// not convert is a message naming the param, and nothing is sent.
func (e *endpoint) messageParams(values map[string]string) (map[string]any, string) {
	if len(e.message) == 0 {
		return nil, ""
	}
	out := make(map[string]any, len(e.message))
	for _, p := range e.message {
		text := p.text
		if p.template {
			text = config.Substitute(text, values)
		}
		typ := e.data[p.key].Type
		v, ok := config.ConvertParam(typ, text)
		if !ok {
			return nil, fmt.Sprintf("param %s must be of type %s", p.key, typ)
		}
		out[p.key] = v
	}
	return out, ""
}

// authorized checks `Authorization: Bearer <secret>` (SPEC.md §4 step 2):
// lengths first, then the bytes in constant time.
func authorized(r *http.Request, secret []byte) bool {
	h := r.Header.Values("Authorization")
	if len(h) != 1 {
		return false
	}
	scheme, token, ok := strings.Cut(h[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return false
	}
	got := []byte(token)
	if len(got) != len(secret) {
		return false
	}
	return subtle.ConstantTimeCompare(got, secret) == 1
}

// pathValues validates the path parameters (SPEC.md §4 step 4). net/http
// has URL-decoded each once. It returns the values, or why one is
// rejected; the message never repeats the value.
func (e *endpoint) pathValues(r *http.Request) (map[string]string, string) {
	values := make(map[string]string, len(e.params))
	for _, p := range e.params {
		v := r.PathValue(p.name)
		if len(v) > MaxParamBytes {
			return nil, fmt.Sprintf("parameter %s is longer than %d bytes", p.name, MaxParamBytes)
		}
		if !p.re.MatchString(v) {
			return nil, fmt.Sprintf("parameter %s does not match its pattern", p.name)
		}
		values[p.name] = v
	}
	return values, ""
}

// readBody is SPEC.md §4 step 5, but for the trailing newline a message
// body gets: the body as sent, checked against the endpoint's rule. On
// failure it returns the status and message of the response.
func (s *Server) readBody(w http.ResponseWriter, r *http.Request, e *endpoint) ([]byte, int, string) {
	body, status, msg := readCapped(w, r, e.maxBody)
	if status != 0 {
		return nil, status, msg
	}
	switch e.body {
	case config.BodyRequired:
		if strings.TrimSpace(string(body)) == "" {
			return nil, http.StatusBadRequest, "a body is required"
		}
	case config.BodyNone:
		if len(body) > 0 {
			return nil, http.StatusBadRequest, "this endpoint takes no body"
		}
	}
	return body, 0, ""
}

// readCapped reads the body, at most limit bytes. On failure it returns the
// status and message of the response.
func readCapped(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, int, string) {
	tooLarge := fmt.Sprintf("the body is larger than %d bytes", limit)
	if r.ContentLength > limit {
		return nil, http.StatusRequestEntityTooLarge, tooLarge
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			return nil, http.StatusRequestEntityTooLarge, tooLarge
		}
		return nil, http.StatusBadRequest, "cannot read the body"
	}
	return body, 0, ""
}
