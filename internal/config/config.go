// Package config loads and validates decree-go.yml (SPEC.md §3).
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"time"

	"gopkg.in/yaml.v3"
)

// Defaults of SPEC.md §3.
const (
	DefaultConfigPath = "./decree-go.yml"
	// DefaultProject is the config's directory, or its parent when the
	// config is in .decree/ (see Load).
	DefaultProject   = "."
	DefaultListen    = "127.0.0.1:8801"
	DefaultSecretEnv = "DECREE_GO_SECRET"
	DefaultDecree    = "decree"
	DefaultInterval  = 2 * time.Second
	// DefaultGrace is how long after startup /healthz is healthy without
	// a connection to decree's socket, so a supervised daemon can come up.
	DefaultGrace        = 10 * time.Second
	DefaultMaxInFlight  = 64
	DefaultMaxBodyBytes = 262144
	DefaultRateWindow   = 60 * time.Second
	DefaultRateMax      = 60
	DefaultRateFailMax  = 10
	DefaultBody         = BodyRequired
	// DefaultReplyBody is the body rule of a reply endpoint: the body is
	// an optional note.
	DefaultReplyBody = BodyOptional
	DefaultAction    = ActionEmit

	// ListenEnv overrides `listen` when set.
	ListenEnv = "DECREE_GO_LISTEN"
	// OpenAPIEnv switches GET /openapi.json on (true) or off (false, the
	// default). It is read at startup.
	OpenAPIEnv = "DECREE_GO_OPENAPI"
	// DaemonEnv overrides `daemon.enabled` when set: true or false. The
	// container image sets it to false.
	DaemonEnv = "DECREE_GO_DAEMON"
)

// Body rules of an endpoint.
const (
	BodyRequired = "required"
	BodyOptional = "optional"
	BodyNone     = "none"
)

// Actions of an endpoint.
const (
	// ActionEmit queues a new message with `decree emit`.
	ActionEmit = "emit"
	// ActionReply replies to a run waiting in a reply state with
	// `decree reply`.
	ActionReply = "reply"
	// ActionRead serves files from one machine's state/ folder, read-only.
	ActionRead = "read"
	// ActionStatus answers one run's status: what `decree status <id>
	// --format json` prints, unchanged.
	ActionStatus = "status"
)

// Config is a loaded decree-go.yml.
type Config struct {
	// File is the absolute path of the config file.
	File string `yaml:"-"`
	// Dir is the directory of the config file.
	Dir string `yaml:"-"`
	// ProjectDir is Project resolved against Dir.
	ProjectDir string `yaml:"-"`

	Project   string `yaml:"project"`
	Listen    string `yaml:"listen"`
	SecretEnv string `yaml:"secret_env"`
	Decree    string `yaml:"decree"`
	Daemon    Daemon `yaml:"daemon"`
	Limits    Limits `yaml:"limits"`
	// NATS is the connection of the NATS endpoints; nil when the key is
	// absent.
	NATS *NATS `yaml:"nats"`
	// MCP serves the Model Context Protocol on the HTTP server (SPEC.md
	// §17); nil when the key is absent.
	MCP       *MCP       `yaml:"mcp"`
	Endpoints []Endpoint `yaml:"endpoints"`
}

// Defaults of the mcp: block (SPEC.md §17).
const (
	DefaultMCPPath      = "/mcp"
	DefaultMCPSecretEnv = "DECREE_GO_MCP_SECRET"
)

// MCP is the Model Context Protocol server, on decree-go's HTTP server
// at Path, over the Streamable HTTP transport (SPEC.md §17).
type MCP struct {
	// Path is where it is served. It takes effect only on restart.
	Path string `yaml:"path"`
	// SecretEnv names the environment variable holding its bearer secret.
	SecretEnv string `yaml:"secret_env"`
	// ReplyMachines are the machines whose waiting runs a reply_<machine>
	// tool may answer; none by default.
	ReplyMachines []string `yaml:"reply_machines"`
}

// NATS is the one connection to a NATS server that every NATS endpoint
// fetches through (SPEC.md §15). It takes effect only on restart.
type NATS struct {
	// URL is the server, or a comma-separated list of them.
	URL string `yaml:"url"`
	// CredsEnv names the environment variable holding a user credentials
	// file's contents (a JWT and its nkey seed).
	CredsEnv string `yaml:"creds_env"`
	// NkeyEnv names the environment variable holding a user nkey seed.
	NkeyEnv string `yaml:"nkey_env"`
	// TLSCA is a PEM file of the CAs that sign the server's certificate,
	// relative to the config file.
	TLSCA string `yaml:"tls_ca"`
	// Name is the connection's name, as the server shows it.
	Name string `yaml:"name"`
	// Egress publishes the daemon's run events to JetStream (SPEC.md
	// §16); nil when the key is absent. It takes effect only on restart.
	Egress *NATSEgress `yaml:"egress"`
}

// DefaultEgressSubjectPrefix is nats.egress.subject_prefix's default.
const DefaultEgressSubjectPrefix = "decree"

// NATSEgress publishes every run event the daemon's socket streams to
// JetStream, on its own socket and NATS connections (SPEC.md §16).
type NATSEgress struct {
	// Project names the project: the key of its cursor in the KV bucket,
	// and each event's ce-source.
	Project string `yaml:"project"`
	// SubjectPrefix opens every subject: <prefix>.runs.<machine>.<run>.<type>.
	SubjectPrefix string `yaml:"subject_prefix"`
	// Machines limits the events to runs whose root run's machine is one
	// of them; every machine when empty.
	Machines []string `yaml:"machines"`
}

// Prefix is subject_prefix, or its default.
func (e *NATSEgress) Prefix() string {
	if e.SubjectPrefix == "" {
		return DefaultEgressSubjectPrefix
	}
	return e.SubjectPrefix
}

// StreamSubject is the subjects a stream must cover for the egress:
// <prefix>.runs.>.
func (e *NATSEgress) StreamSubject() string {
	return e.Prefix() + ".runs.>"
}

// NATSSource is where a NATS endpoint takes its messages: a durable pull
// consumer of a JetStream stream for emit and reply, or, for status and
// read, plain request-reply on Subject alone.
type NATSSource struct {
	Stream string `yaml:"stream"`
	// Consumer is the durable pull consumer, created when missing.
	Consumer string `yaml:"consumer"`
	// Subject is the consumer's filter subject. A reply endpoint's has no
	// wildcard.
	Subject string `yaml:"subject"`
	// DeadLetter is the subject a message decree refuses (-32602) is
	// published to before it is termed; "" for none.
	DeadLetter string `yaml:"dead_letter"`
}

// HasNATSEndpoints reports whether any endpoint takes a NATS source.
func (c *Config) HasNATSEndpoints() bool {
	for _, e := range c.Endpoints {
		if e.NATS != nil {
			return true
		}
	}
	return false
}

// EmitMachines are the machines the emit endpoints name, HTTP and NATS:
// the ones whose credits decree-go keeps.
func (c *Config) EmitMachines() []string {
	var out []string
	for _, e := range c.Endpoints {
		if e.Action == ActionEmit && e.Message != nil && e.Message.Machine != "" {
			out = append(out, e.Message.Machine)
		}
	}
	return out
}

// Machines are the machines the config names, each once and sorted: those
// whose machine.yml validation reads, so a reload watches them (SPEC.md
// §8). A name validation refuses as a machine name is left out.
func (c *Config) Machines() []string {
	seen := map[string]bool{}
	add := func(name string) {
		if machineNameProblem(name) == "" {
			seen[name] = true
		}
	}
	for _, e := range c.Endpoints {
		if e.Message != nil {
			add(e.Message.Machine)
		}
		if e.Read != nil {
			add(e.Read.Machine)
		}
	}
	if c.MCP != nil {
		for _, m := range c.MCP.ReplyMachines {
			add(m)
		}
	}
	if c.NATS != nil && c.NATS.Egress != nil {
		for _, m := range c.NATS.Egress.Machines {
			add(m)
		}
	}
	out := make([]string, 0, len(seen))
	for m := range seen {
		out = append(out, m)
	}
	sort.Strings(out)
	return out
}

// Daemon configures the supervised `decree daemon`.
type Daemon struct {
	Enabled  bool     `yaml:"enabled"`
	Interval Duration `yaml:"interval"`
	// Grace is the start-up grace period of /healthz: until it ends, not
	// yet being connected to decree's socket is healthy.
	Grace Duration `yaml:"grace"`
}

// Limits are the request body cap, the two rate budgets (SPEC.md §6) and
// the emits in flight for a machine without a queue bound (§4).
type Limits struct {
	MaxBodyBytes int64    `yaml:"max_body_bytes"`
	RateWindow   Duration `yaml:"rate_window"`
	RateMax      int      `yaml:"rate_max"`
	RateFailMax  int      `yaml:"rate_fail_max"`
	MaxInFlight  int      `yaml:"max_in_flight"`
}

// Paths served besides the endpoints (SPEC.md §7). A configured endpoint
// may use neither.
const (
	HealthPath  = "/healthz"
	OpenAPIPath = "/openapi.json"
)

// Endpoint is one configured endpoint.
type Endpoint struct {
	// Path is an HTTP endpoint's path; "" for a NATS endpoint.
	Path string `yaml:"path"`
	// NATS is a NATS endpoint's source, in place of Path; nil for an
	// HTTP endpoint.
	NATS *NATSSource `yaml:"nats"`
	// Action is ActionEmit, ActionReply or ActionRead.
	Action    string            `yaml:"action"`
	SecretEnv string            `yaml:"secret_env"`
	Patterns  map[string]string `yaml:"patterns"`
	Body      string            `yaml:"body"`
	// MaxBodyBytes caps this endpoint's body in place of
	// limits.max_body_bytes; nil when the key is absent.
	MaxBodyBytes *int64 `yaml:"max_body_bytes"`
	// MCP is whether an emit or read endpoint is an MCP tool; nil when the
	// key is absent, which does not offer it (see OfferedOverMCP).
	MCP *bool `yaml:"mcp"`
	// Message is what an emit endpoint queues; nil when the key is absent.
	Message *Message `yaml:"message"`
	// Reply is what a reply endpoint sends; nil when the key is absent.
	Reply *Reply `yaml:"reply"`
	// Read is what a read endpoint serves; nil when the key is absent.
	Read *Read `yaml:"read"`
	// Status is the run a status endpoint reports; nil when the key is
	// absent. A NATS status endpoint has none: each request names its run.
	Status *Status `yaml:"status"`
}

// Name names the endpoint in errors and logs: its path, or
// nats:<stream>/<consumer> for a NATS endpoint, never its subject. A
// NATS request endpoint (status or read), which has neither stream nor
// consumer, is nats:<subject>: its subject is concrete, and the config's.
func (e Endpoint) Name() string {
	if e.NATS != nil {
		if e.NATS.IsRequest() {
			return "nats:" + e.NATS.Subject
		}
		return "nats:" + e.NATS.Stream + "/" + e.NATS.Consumer
	}
	return e.Path
}

// IsRequest reports whether the source is plain NATS request-reply: a
// subject without a stream, consumer or dead letter.
func (s *NATSSource) IsRequest() bool {
	return s.Stream == "" && s.Consumer == "" && s.DeadLetter == "" && s.Subject != ""
}

// IsNATSRequest reports whether the endpoint answers NATS requests: a
// status or read endpoint with a NATS source.
func (e Endpoint) IsNATSRequest() bool {
	return e.NATS != nil && (e.Action == ActionStatus || e.Action == ActionRead)
}

// ParamPattern is the pattern of the path parameter name, unanchored: the
// endpoint's own, else WaitIDPattern for a parameter a reply endpoint
// uses in reply.to, else DefaultParamPattern.
func (e Endpoint) ParamPattern(name string) string {
	if p, ok := e.Patterns[name]; ok {
		return p
	}
	if e.Action == ActionReply && e.Reply != nil && placeholderUses(e.Reply.To, name) {
		return WaitIDPattern
	}
	if e.Action == ActionStatus && e.Status != nil && placeholderUses(e.Status.Run, name) {
		return RunIDPattern
	}
	return DefaultParamPattern
}

// BodyLimit is the largest body the endpoint takes, in bytes: its own
// max_body_bytes, or limits.max_body_bytes.
func (e Endpoint) BodyLimit(c *Config) int64 {
	if e.MaxBodyBytes != nil {
		return *e.MaxBodyBytes
	}
	return c.Limits.MaxBodyBytes
}

// EffectiveSecretEnv is the endpoint's secret_env, or the top-level one.
func (e Endpoint) EffectiveSecretEnv(c *Config) string {
	if e.SecretEnv != "" {
		return e.SecretEnv
	}
	return c.SecretEnv
}

// Message is what an endpoint emits.
type Message struct {
	Machine string `yaml:"machine"`
	Params  Params `yaml:"params"`
}

// Reply is what a reply endpoint sends: `decree reply <to> <event>`.
// Both may hold {{name}} placeholders for path parameters.
type Reply struct {
	// To is the wait id, or run id, of the run waiting in a reply state.
	To string `yaml:"to"`
	// Event is the event the run takes.
	Event string `yaml:"event"`
}

// Read is what a read endpoint serves: a file or directory under one
// machine's state/ folder.
type Read struct {
	// Machine is the machine whose state/ folder is served.
	Machine string `yaml:"machine"`
	// Path is relative to the state/ folder, "" for the whole folder. It
	// may hold {{name}} placeholders for path parameters.
	Path string `yaml:"path"`
}

// Status is what a status endpoint reports: one run's status.
type Status struct {
	// Run is the run id, a string that may hold {{name}} placeholders
	// for path parameters, such as '{{id}}'.
	Run string `yaml:"run"`
}

// StateDir is the state/ folder of a machine in a project.
func StateDir(projectDir, machine string) string {
	return filepath.Join(projectDir, ".decree", "machines", machine, "state")
}

// Param is one `params` entry, kept in the order of the config.
type Param struct {
	Key string
	// Value is the YAML value; validation checks it is a scalar, or, for
	// a NATS endpoint, a ParamSource mapping.
	Value *yaml.Node
}

// Source is where a NATS endpoint's param takes its value, when the value
// is a mapping such as { from: subject_token, index: 1, pattern: '[a-z]+' }:
// nil for a scalar, or an error naming what is wrong with the mapping.
func (p Param) Source() (*ParamSource, error) {
	if p.Value == nil || p.Value.Kind != yaml.MappingNode {
		return nil, nil
	}
	return parseParamSource(p.Value)
}

// FromSubjectToken is the one ParamSource.From: a token of the message's
// subject.
const FromSubjectToken = "subject_token"

// ParamSource is a param taken from each NATS message rather than the
// config.
type ParamSource struct {
	From string
	// Index is the subject token's position, from 0.
	Index int
	// Pattern is the regular expression the token must fully match
	// (anchored automatically); required.
	Pattern string
	// Line is where the mapping is in the config.
	Line int
}

// parseParamSource reads a param's mapping value. Unknown keys are an
// error.
func parseParamSource(n *yaml.Node) (*ParamSource, error) {
	src := &ParamSource{Index: -1, Line: n.Line}
	seen := map[string]bool{}
	for i := 0; i+1 < len(n.Content); i += 2 {
		k, v := n.Content[i], n.Content[i+1]
		if seen[k.Value] {
			return nil, fmt.Errorf("line %d: duplicate key %q", k.Line, k.Value)
		}
		seen[k.Value] = true
		switch k.Value {
		case "from":
			if v.Kind != yaml.ScalarNode {
				return nil, fmt.Errorf("line %d: from must be a string", v.Line)
			}
			src.From = v.Value
		case "index":
			if v.Kind != yaml.ScalarNode || v.Tag != "!!int" {
				return nil, fmt.Errorf("line %d: index must be an integer", v.Line)
			}
			if err := v.Decode(&src.Index); err != nil {
				return nil, fmt.Errorf("line %d: index: %w", v.Line, err)
			}
		case "pattern":
			if v.Kind != yaml.ScalarNode {
				return nil, fmt.Errorf("line %d: pattern must be a string", v.Line)
			}
			src.Pattern = v.Value
		default:
			return nil, fmt.Errorf("line %d: field %s not found in a param source (from, index, pattern)", k.Line, k.Value)
		}
	}
	return src, nil
}

// Params are the `params` of a message, in config order.
type Params []Param

// UnmarshalYAML reads a mapping, keeping its order.
func (p *Params) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.MappingNode {
		return fmt.Errorf("line %d: params must be a mapping", n.Line)
	}
	out := make(Params, 0, len(n.Content)/2)
	seen := map[string]bool{}
	for i := 0; i+1 < len(n.Content); i += 2 {
		k, v := n.Content[i], n.Content[i+1]
		if k.Kind != yaml.ScalarNode {
			return fmt.Errorf("line %d: a params key must be a string", k.Line)
		}
		if seen[k.Value] {
			return fmt.Errorf("line %d: duplicate params key %q", k.Line, k.Value)
		}
		seen[k.Value] = true
		out = append(out, Param{Key: k.Value, Value: v})
	}
	*p = out
	return nil
}

// checkRemovedKeys reports a top-level RemovedKey. A document that does
// not parse is left to the decoder, which says why.
func checkRemovedKeys(data []byte) error {
	var doc yaml.Node
	if yaml.Unmarshal(data, &doc) != nil || len(doc.Content) == 0 {
		return nil
	}
	root := doc.Content[0]
	if root.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(root.Content); i += 2 {
		if k := root.Content[i]; k.Value == RemovedKey {
			return fmt.Errorf("line %d: %s %s", k.Line, RemovedKey, removedKeyError)
		}
	}
	return nil
}

func defaults() Config {
	return Config{
		// Empty means DefaultProject, which Load resolves.
		Project:   "",
		Listen:    DefaultListen,
		SecretEnv: DefaultSecretEnv,
		Decree:    DefaultDecree,
		Daemon:    Daemon{Enabled: true, Interval: Duration(DefaultInterval), Grace: Duration(DefaultGrace)},
		Limits: Limits{
			MaxBodyBytes: DefaultMaxBodyBytes,
			RateWindow:   Duration(DefaultRateWindow),
			RateMax:      DefaultRateMax,
			RateFailMax:  DefaultRateFailMax,
			MaxInFlight:  DefaultMaxInFlight,
		},
	}
}

// Load reads the config file at path and applies the defaults and the
// DECREE_GO_LISTEN and DECREE_GO_DAEMON overrides. It does not validate beyond the YAML: unknown
// keys and malformed values are errors, everything else is Validate's job.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	c, err := Parse(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	c.File = abs
	c.Dir = filepath.Dir(abs)
	c.ProjectDir = c.Project
	switch {
	case c.Project == "" && filepath.Base(c.Dir) == ".decree":
		// The config lives in the project's .decree/, as in the container.
		c.ProjectDir = filepath.Dir(c.Dir)
	case c.Project == "":
		c.ProjectDir = c.Dir
	case !filepath.IsAbs(c.ProjectDir):
		c.ProjectDir = filepath.Join(c.Dir, c.ProjectDir)
	}
	return c, nil
}

// OpenAPIEnabled reads OpenAPIEnv: true or false, and false when it is
// unset or empty. Any other value is an error.
func OpenAPIEnabled() (bool, error) {
	switch v := os.Getenv(OpenAPIEnv); v {
	case "", "false":
		return false, nil
	case "true":
		return true, nil
	default:
		return false, fmt.Errorf("%s is %q; it must be true or false", OpenAPIEnv, v)
	}
}

// RemovedKey is the top-level key that configured the built-in endpoints
// before every endpoint was configured. It is built from parts so that a
// search of the repository for it finds only history.
const RemovedKey = "built" + "ins"

// removedKeyError names what replaced RemovedKey.
const removedKeyError = "is no longer accepted: every endpoint is configured. " +
	"Reply to a run waiting in a reply state with an endpoint of `action: reply` " +
	"(its own path, secret_env, patterns and reply: { to: '{{wait_id}}', event: approve }), " +
	"and serve GET " + OpenAPIPath + " by setting " + OpenAPIEnv + "=true"

// Parse decodes a config document. Unknown keys are an error, and
// RemovedKey an error that names the endpoint `action` form.
func Parse(data []byte) (*Config, error) {
	if err := checkRemovedKeys(data); err != nil {
		return nil, err
	}
	c := defaults()
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&c); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, errors.New("the config is empty")
		}
		return nil, err
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return nil, errors.New("the config must be a single YAML document")
	}
	if c.MCP != nil {
		if c.MCP.Path == "" {
			c.MCP.Path = DefaultMCPPath
		}
		if c.MCP.SecretEnv == "" {
			c.MCP.SecretEnv = DefaultMCPSecretEnv
		}
	}
	// Defaults inside endpoints are applied after decoding: a struct-level
	// UnmarshalYAML would lose the decoder's KnownFields check.
	for i := range c.Endpoints {
		e := &c.Endpoints[i]
		if e.Action == "" {
			e.Action = DefaultAction
		}
		// A read or status endpoint takes no body, nor a NATS endpoint,
		// whose message data is the body: validation reports one set.
		if e.Body == "" && e.Action != ActionRead && e.Action != ActionStatus && e.NATS == nil {
			e.Body = DefaultBody
			if e.Action == ActionReply {
				e.Body = DefaultReplyBody
			}
		}
	}
	if v, ok := os.LookupEnv(ListenEnv); ok && v != "" {
		c.Listen = v
	}
	switch v := os.Getenv(DaemonEnv); v {
	case "":
	case "true", "false":
		c.Daemon.Enabled = v == "true"
	default:
		return nil, fmt.Errorf("%s is %q; it must be true or false", DaemonEnv, v)
	}
	return &c, nil
}
