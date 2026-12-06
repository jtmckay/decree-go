package config

import (
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

// MaxIdempotencyKey is the longest idempotency_key decree takes.
const MaxIdempotencyKey = 255

// NATSIdempotencyPrefix opens every idempotency_key of a NATS emit:
// nats:<stream>:<Nats-Msg-Id or stream sequence>.
const NATSIdempotencyPrefix = "nats:"

// hashedMsgIDLen is the length of a Nats-Msg-Id replaced by its SHA-256
// in hex, the longest id part a key may need.
const hashedMsgIDLen = 64

// natsNameRE is a JetStream stream or consumer name: no whitespace, no
// '.', '*' or '>', and no path separator.
var natsNameRE = regexp.MustCompile(`^[^\s.*>/\\]+$`)

// SubjectTokens splits a subject into its tokens.
func SubjectTokens(subject string) []string {
	return strings.Split(subject, ".")
}

// subjectProblem says what is wrong with a subject, or "" when it is
// valid: non-empty tokens without whitespace, '*' only as a whole token,
// and '>' only as the whole last one. concrete forbids both wildcards.
func subjectProblem(subject string, concrete bool) string {
	if subject == "" {
		return "is required"
	}
	tokens := SubjectTokens(subject)
	for i, tok := range tokens {
		switch {
		case tok == "":
			return "has an empty token"
		case strings.ContainsAny(tok, " \t\r\n"):
			return "holds whitespace"
		case tok == "*" || (tok == ">" && i == len(tokens)-1):
			if concrete {
				return "holds a wildcard; it must be a concrete subject"
			}
		case strings.ContainsAny(tok, "*>"):
			return "uses a wildcard that is not a whole token, or > that is not the last"
		}
	}
	return ""
}

// natsConfig checks the nats: block: present with a url whenever an
// endpoint takes a NATS source.
func (v *validator) natsConfig() {
	n := v.c.NATS
	if n == nil {
		if v.c.HasNATSEndpoints() {
			v.add("", RuleNATS, "nats: a NATS endpoint needs the top-level nats: { url } block")
		}
		return
	}
	if n.URL == "" {
		v.add("", RuleNATS, "nats.url is required")
	}
	for _, u := range strings.Split(n.URL, ",") {
		if n.URL == "" {
			break
		}
		pu, err := url.Parse(strings.TrimSpace(u))
		if err != nil || pu.Host == "" {
			v.add("", RuleNATS, "nats.url: %q is not a URL such as nats://host:4222", redactURL(u))
			continue
		}
		switch pu.Scheme {
		case "nats", "tls", "ws", "wss":
		default:
			v.add("", RuleNATS, "nats.url: scheme %q is not nats, tls, ws or wss", pu.Scheme)
		}
	}
	if n.CredsEnv != "" && n.NkeyEnv != "" {
		v.add("", RuleNATS, "nats: creds_env and nkey_env cannot both be set")
	}
	for _, f := range []struct{ key, env string }{{"nats.creds_env", n.CredsEnv}, {"nats.nkey_env", n.NkeyEnv}} {
		if f.env != "" && !envNameRE.MatchString(f.env) {
			v.add("", RuleNATS, "%s: %q is not an environment variable name", f.key, f.env)
		}
	}
	if n.TLSCA != "" {
		if _, err := os.ReadFile(v.c.NATSTLSCA()); err != nil {
			v.add("", RuleNATS, "nats.tls_ca: %v", err)
		}
	}
	if n.Egress != nil {
		v.natsEgress(n.Egress)
	}
}

// kvKeyRE is a JetStream KV key: letters, digits and -/_=., not opening
// or closing with '.'.
var kvKeyRE = regexp.MustCompile(`^[-/_=a-zA-Z0-9]([-/_=.a-zA-Z0-9]*[-/_=a-zA-Z0-9])?$`)

// natsEgress checks the nats.egress block (SPEC.md §16).
func (v *validator) natsEgress(e *NATSEgress) {
	switch {
	case e.Project == "":
		v.add("", RuleNATS, "nats.egress.project is required")
	case !kvKeyRE.MatchString(e.Project):
		v.add("", RuleNATS, "nats.egress.project %q must be letters, digits and -/_=. (not first or last), a JetStream KV key", e.Project)
	}
	if e.SubjectPrefix != "" {
		if p := subjectProblem(e.SubjectPrefix, true); p != "" {
			v.add("", RuleNATS, "nats.egress.subject_prefix %s", p)
		}
	}
	seen := map[string]bool{}
	for _, m := range e.Machines {
		if seen[m] {
			v.add("", RuleNATS, "nats.egress.machines: %s is named twice", m)
			continue
		}
		seen[m] = true
		if m == "" || strings.ContainsAny(m, `/\{}`) || strings.HasPrefix(m, ".") {
			v.add("", RuleNATS, "nats.egress.machines: %q is not a machine name", m)
			continue
		}
		md, ok := v.machines[m]
		if !ok {
			md = loadMachine(v.c.ProjectDir, m)
			v.machines[m] = md
		}
		if md.err != "" {
			// A machine the project lacks: the socket would refuse the
			// subscribe.
			v.add("", md.rule, "nats.egress.machines: %s", md.err)
		}
	}
}

var envNameRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// NATSTLSCA is nats.tls_ca resolved against the config's directory, or "".
func (c *Config) NATSTLSCA() string {
	if c.NATS == nil || c.NATS.TLSCA == "" {
		return ""
	}
	if filepath.IsAbs(c.NATS.TLSCA) {
		return c.NATS.TLSCA
	}
	return filepath.Join(c.Dir, c.NATS.TLSCA)
}

// redactURL drops a URL's user info, which may hold a password, so it
// can be shown.
func redactURL(s string) string {
	u, err := url.Parse(strings.TrimSpace(s))
	if err != nil {
		return "(unparsable)"
	}
	u.User = nil
	return u.String()
}

// RedactURL is nats.url without user info, for logs.
func RedactURL(s string) string {
	parts := strings.Split(s, ",")
	for i, p := range parts {
		parts[i] = redactURL(p)
	}
	return strings.Join(parts, ",")
}

// natsEndpoint checks an endpoint with a NATS source (SPEC.md §15).
func (v *validator) natsEndpoint(e Endpoint, seen map[string]bool) {
	name, src := e.Name(), e.NATS
	if e.Path != "" {
		v.add(name, RuleNATS, "path is not allowed with nats: an endpoint takes either")
	}
	if e.SecretEnv != "" {
		v.add(name, RuleNATS, "secret_env is not allowed with nats: the NATS account's publish permissions guard the subject")
	}
	if len(e.Patterns) > 0 {
		v.add(name, RuleNATS, "patterns is not allowed with nats: a param from a subject token declares its own pattern")
	}
	if e.Body != "" {
		v.add(name, RuleNATS, "body is not allowed with nats: the message's data is the body")
	}
	if e.Action == ActionStatus || e.Action == ActionRead {
		v.natsRequest(e, seen)
		return
	}
	if e.Status != nil {
		v.add(name, RuleConfig, "status is not allowed with action: %s", e.Action)
	}
	for _, f := range []struct{ key, value string }{{"nats.stream", src.Stream}, {"nats.consumer", src.Consumer}} {
		switch {
		case f.value == "":
			v.add(name, RuleNATS, "%s is required", f.key)
		case !natsNameRE.MatchString(f.value):
			v.add(name, RuleNATS, "%s %q must not hold whitespace, '.', '*', '>' or a path separator", f.key, f.value)
		}
	}
	if len(NATSIdempotencyPrefix)+len(src.Stream)+1+hashedMsgIDLen > MaxIdempotencyKey {
		v.add(name, RuleNATS, "nats.stream is too long for an idempotency key nats:<stream>:<id> of at most %d bytes", MaxIdempotencyKey)
	}
	if src.Stream != "" && src.Consumer != "" {
		key := src.Stream + "\x00" + src.Consumer
		if seen[key] {
			v.add(name, RuleNATS, "duplicate consumer: another endpoint uses this stream and consumer")
		}
		seen[key] = true
	}
	concrete := e.Action == ActionReply
	if p := subjectProblem(src.Subject, concrete); p != "" {
		if concrete && strings.Contains(p, "wildcard") {
			p += ", so each machine's replies have their own subject and publish permission"
		}
		v.add(name, RuleNATS, "nats.subject %s", p)
	}
	if src.DeadLetter != "" {
		if p := subjectProblem(src.DeadLetter, true); p != "" {
			v.add(name, RuleNATS, "nats.dead_letter %s", p)
		}
	}

	switch e.Action {
	case ActionEmit:
		if e.Reply != nil {
			v.add(name, RuleConfig, "reply is not allowed with action: emit")
		}
		if e.Read != nil {
			v.add(name, RuleConfig, "read is not allowed with action: emit")
		}
		v.natsEmit(e)
	case ActionReply:
		if e.Message != nil {
			v.add(name, RuleConfig, "message is not allowed with action: reply")
		}
		if e.Reply != nil {
			v.add(name, RuleNATS, "reply is not allowed with nats: each message's payload is { \"to\", \"event\", \"note\" }")
		}
		if e.Read != nil {
			v.add(name, RuleConfig, "read is not allowed with action: reply")
		}
	case "event":
		v.add(name, RuleConfig, "action: event is now action: reply; use action: reply")
	default:
		v.add(name, RuleConfig, "action: %q is not emit, reply, read or status", e.Action)
	}
}

// natsRequest checks a status or read endpoint with a NATS source: plain
// request-reply on a concrete subject, with no stream or consumer
// (SPEC.md §15, Requests).
func (v *validator) natsRequest(e Endpoint, seen map[string]bool) {
	name, src := e.Name(), e.NATS
	if src.Stream != "" || src.Consumer != "" {
		v.add(name, RuleNATS, "nats.stream and nats.consumer are not allowed with action: %s, which answers requests on nats.subject alone", e.Action)
	}
	if src.DeadLetter != "" {
		v.add(name, RuleNATS, "nats.dead_letter is not allowed with action: %s, which answers each request", e.Action)
	}
	if p := subjectProblem(src.Subject, true); p != "" {
		v.add(name, RuleNATS, "nats.subject %s", p)
	}
	if src.Subject != "" {
		key := "subject\x00" + src.Subject
		if seen[key] {
			v.add(name, RuleNATS, "duplicate subject: another endpoint answers requests on it")
		}
		seen[key] = true
	}
	switch e.Action {
	case ActionStatus:
		v.statusExclusive(e)
		if e.Status != nil {
			v.add(name, RuleNATS, "status is not allowed with nats: each request's payload is { \"id\": \"<run id>\" }")
		}
	case ActionRead:
		if e.Message != nil {
			v.add(name, RuleConfig, "message is not allowed with action: read, which serves files and queues nothing")
		}
		if e.Reply != nil {
			v.add(name, RuleConfig, "reply is not allowed with action: read, which serves files and replies to nothing")
		}
		if e.Status != nil {
			v.add(name, RuleConfig, "status is not allowed with action: read; a run's status is action: status")
		}
		if e.Read == nil {
			v.add(name, RuleMachine, "action: read requires read: { machine, path }")
			return
		}
		if p := e.Read.Path; p != "" {
			if strings.HasPrefix(p, "/") {
				v.add(name, RuleConfig, "read.path %q must be relative to the machine's state/ folder", p)
			}
			if placeholderRE.MatchString(p) {
				v.add(name, RulePlaceholders, "read.path: a NATS endpoint has no path parameters; each request's payload names { \"path\" } below read.path")
			}
			for _, seg := range strings.Split(strings.TrimPrefix(p, "/"), "/") {
				if !ValidSegment(placeholderRE.ReplaceAllString(seg, "x")) {
					v.add(name, RuleConfig, "read.path segment %q must match %s and not start with a dot", seg, segmentRE)
				}
			}
		}
		v.machine(name, "read.machine", e.Read.Machine)
	}
}

// natsEmit checks a NATS emit endpoint's message: steps 3–5, with params
// from subject tokens in place of path placeholders.
func (v *validator) natsEmit(e Endpoint) {
	name := e.Name()
	if e.Message == nil {
		v.add(name, RuleMachine, "action: emit requires message: { machine, params }")
		return
	}
	tokens := SubjectTokens(e.NATS.Subject)
	open := len(tokens) > 0 && tokens[len(tokens)-1] == ">"
	sources := map[string]bool{}
	for _, p := range e.Message.Params {
		s, err := p.Source()
		if err != nil {
			v.add(name, RuleNATS, "params.%s: %v", p.Key, err)
			sources[p.Key] = true
			continue
		}
		if s == nil {
			if p.Value.Kind != yaml.ScalarNode {
				v.add(name, RulePlaceholders, "params.%s: must be a string, int or bool, or { from: subject_token, index, pattern }, not a %s", p.Key, kindName(p.Value))
			} else if p.Value.Tag == "!!str" && placeholderRE.MatchString(p.Value.Value) {
				v.add(name, RulePlaceholders, "params.%s: a NATS endpoint has no path parameters; take a value from the subject with { from: subject_token, index, pattern }", p.Key)
			}
			continue
		}
		sources[p.Key] = true
		if s.From != FromSubjectToken {
			v.add(name, RuleNATS, "params.%s: from %q is not subject_token", p.Key, s.From)
		}
		switch {
		case s.Index < 0:
			v.add(name, RuleNATS, "params.%s: index is required, 0 or more", p.Key)
		case !open && e.NATS.Subject != "" && s.Index >= len(tokens):
			v.add(name, RuleNATS, "params.%s: index %d is past the subject's %d tokens", p.Key, s.Index, len(tokens))
		}
		if s.Pattern == "" {
			v.add(name, RuleNATS, "params.%s: a param from a subject token must declare a pattern", p.Key)
		} else if _, err := regexp.Compile(`^(?:` + s.Pattern + `)$`); err != nil {
			v.add(name, RulePatterns, "params.%s: pattern does not compile: %v", p.Key, err)
		}
	}

	md := v.machine(name, "message.machine", e.Message.Machine)
	if md == nil {
		return
	}
	for _, p := range e.Message.Params {
		spec, ok := md.Data[p.Key]
		if !ok {
			v.add(name, RuleParams, "params.%s: machine %s has no data %q", p.Key, e.Message.Machine, p.Key)
			continue
		}
		if sources[p.Key] || p.Value.Kind != yaml.ScalarNode || placeholderRE.MatchString(p.Value.Value) {
			continue // converted per message, or reported above
		}
		got := scalarType(p.Value)
		if got != spec.Type && !(spec.Type == "number" && (got == "int" || got == "float")) {
			v.add(name, RuleParams, "params.%s: %s is %s, the value is %s", p.Key, p.Key, spec.Type, got)
		}
	}
}
