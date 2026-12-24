package config

import (
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// Rules of SPEC.md §3, Validation, used in Error.Rule.
const (
	RulePath         = "path"         // step 1
	RulePatterns     = "patterns"     // step 2
	RulePlaceholders = "placeholders" // step 3
	RuleMachine      = "machine"      // step 4
	RuleParams       = "params"       // step 5
	RuleSecrets      = "secrets"      // step 6
	RuleDecree       = "decree"       // step 7
	RuleConfig       = "config"       // values outside the seven steps: endpoints, body, limits, project
	RuleNATS         = "nats"         // the nats: block and NATS endpoints (SPEC.md §15)
)

// MinSecretLen is the shortest accepted secret (SPEC.md §10).
const MinSecretLen = 32

// DefaultParamPattern is a path parameter's pattern when `patterns` sets none.
const DefaultParamPattern = `[A-Za-z0-9_\-!]+`

// Error is one validation failure.
type Error struct {
	// Endpoint is the path of the endpoint the error is about, or "".
	Endpoint string
	// Rule is one of the Rule constants.
	Rule string
	// Msg says what is wrong.
	Msg string
}

func (e Error) Error() string {
	if e.Endpoint != "" {
		return fmt.Sprintf("endpoint %s: %s: %s", e.Endpoint, e.Rule, e.Msg)
	}
	return fmt.Sprintf("%s: %s", e.Rule, e.Msg)
}

// Errors are every validation failure of a config, in a stable order.
type Errors []Error

func (es Errors) Error() string {
	lines := make([]string, len(es))
	for i, e := range es {
		lines[i] = e.Error()
	}
	return strings.Join(lines, "\n")
}

// Options control Validate.
type Options struct {
	// SkipDecree skips step 7 (running decree), as a reload that changes
	// neither `decree` nor `project` does (SPEC.md §8).
	SkipDecree bool
}

var (
	pathShape     = regexp.MustCompile(`^/[A-Za-z0-9._\-/{}]+$`)
	paramSegment  = regexp.MustCompile(`^\{(\w+)\}$`)
	placeholderRE = regexp.MustCompile(`\{\{([^{}]*)\}\}`)
)

// PathParams returns the `{name}` parameters of a path, in order. It
// assumes the path passed step 1.
func PathParams(path string) []string {
	var out []string
	for _, seg := range strings.Split(path, "/") {
		if m := paramSegment.FindStringSubmatch(seg); m != nil {
			out = append(out, m[1])
		}
	}
	return out
}

// Validate runs every rule of SPEC.md §3, steps 1–7, and returns all the
// failures, or nil.
func Validate(c *Config, opts Options) Errors {
	v := &validator{c: c, machines: map[string]*machineData{}}
	v.config()
	v.natsConfig()
	v.paths()
	seenSources := map[string]bool{}
	for _, e := range c.Endpoints {
		if e.NATS != nil {
			v.natsEndpoint(e, seenSources)
			continue
		}
		v.endpoint(e)
	}
	v.secrets()
	if !opts.SkipDecree {
		v.decree()
	}
	if len(v.errs) == 0 {
		return nil
	}
	return v.errs
}

type validator struct {
	c        *Config
	errs     Errors
	machines map[string]*machineData
	// hasDecreeDir is whether the project holds .decree/.
	hasDecreeDir bool
}

func (v *validator) add(endpoint, rule, format string, args ...any) {
	v.errs = append(v.errs, Error{Endpoint: endpoint, Rule: rule, Msg: fmt.Sprintf(format, args...)})
}

// config checks the values no numbered step covers.
func (v *validator) config() {
	c := v.c
	if len(c.Endpoints) == 0 {
		v.add("", RuleConfig, "endpoints: at least one endpoint is required")
	}
	if st, err := os.Stat(filepath.Join(c.ProjectDir, ".decree")); err == nil && st.IsDir() {
		v.hasDecreeDir = true
	} else {
		v.add("", RuleConfig, "project: %s holds no .decree/ directory", c.ProjectDir)
	}
	if c.Listen == "" {
		v.add("", RuleConfig, "listen: must not be empty")
	}
	if c.Daemon.Interval <= 0 {
		v.add("", RuleConfig, "daemon.interval: must be positive")
	}
	if c.Daemon.Grace < 0 {
		v.add("", RuleConfig, "daemon.grace: must not be negative")
	}
	if c.Limits.MaxBodyBytes <= 0 {
		v.add("", RuleConfig, "limits.max_body_bytes: must be positive")
	}
	if c.Limits.RateWindow <= 0 {
		v.add("", RuleConfig, "limits.rate_window: must be positive")
	}
	if c.Limits.RateMax <= 0 {
		v.add("", RuleConfig, "limits.rate_max: must be positive")
	}
	if c.Limits.RateFailMax <= 0 {
		v.add("", RuleConfig, "limits.rate_fail_max: must be positive")
	}
	if c.Limits.MaxInFlight <= 0 {
		v.add("", RuleConfig, "limits.max_in_flight: must be positive")
	}
	for _, e := range c.Endpoints {
		v.mcpKey(e)
		v.bodyLimit(e)
		if e.Action == ActionRead || e.Action == ActionStatus || e.NATS != nil {
			continue // none takes a body: readEndpoint, statusEndpoint or natsEndpoint reports one
		}
		switch e.Body {
		case BodyRequired, BodyOptional, BodyNone:
		default:
			v.add(e.Path, RuleConfig, "body: %q is not required, optional or none", e.Body)
		}
	}
}

// MaxEndpointBodyBytes is the largest max_body_bytes of an endpoint: a line
// of decree's socket, which carries the body as a JSON string, holds no
// more than 16 MiB.
const MaxEndpointBodyBytes = 16 << 20

// bodyLimit checks an endpoint's own max_body_bytes.
func (v *validator) bodyLimit(e Endpoint) {
	if e.MaxBodyBytes == nil {
		return
	}
	switch n := *e.MaxBodyBytes; {
	case e.NATS != nil:
		v.add(e.Name(), RuleConfig, "max_body_bytes is not allowed with nats, whose server's max_payload is the limit")
	case e.Action == ActionRead || e.Action == ActionStatus:
		v.add(e.Path, RuleConfig, "max_body_bytes is not allowed with action: %s, which takes no body", e.Action)
	case n <= 0:
		v.add(e.Path, RuleConfig, "max_body_bytes: must be positive")
	case n > MaxEndpointBodyBytes:
		v.add(e.Path, RuleConfig, "max_body_bytes: must be at most %d, the longest line decree's socket takes", MaxEndpointBodyBytes)
	}
}

// reservedRoutes are the routes served besides the endpoints. They are
// reserved whether or not GET /openapi.json is switched on.
var reservedRoutes = []string{"GET " + HealthPath, "GET " + OpenAPIPath}

// paths is step 1, plus the reserved paths of SPEC.md §7.
func (v *validator) paths() {
	mux := http.NewServeMux()
	defer v.mcp(mux)
	seen := map[string]bool{}
	for _, e := range v.c.Endpoints {
		if e.NATS != nil {
			continue // natsEndpoint checks it: it has no path
		}
		p := e.Path
		if !v.pathShape(p) {
			continue
		}
		if reserved := reservedPath(p); reserved != "" {
			v.add(p, RulePath, "is under %s, which is reserved", reserved)
		}
		if seen[p] {
			v.add(p, RulePath, "duplicate path")
			continue
		}
		seen[p] = true
		for _, pattern := range e.Routes() {
			if err := reservedConflict(pattern); err != nil {
				v.add(p, RulePath, "conflicts with a reserved path: %v", err)
				break
			}
			if err := register(mux, pattern); err != nil {
				v.add(p, RulePath, "conflicts with another endpoint: %v", err)
				break
			}
		}
	}
}

// RestParam is the wildcard of the pattern that serves what lies below a
// read endpoint without path parameters: <path>/{rest...}.
const RestParam = "rest"

// Routes are the net/http patterns that serve the endpoint: POST <path>
// for emit and reply; GET <path> for status; GET <path> for read, and
// GET <path>/{rest...} too when the path has no parameters. It assumes
// the path passed step 1.
func (e Endpoint) Routes() []string {
	if e.Action == ActionStatus {
		return []string{http.MethodGet + " " + e.Path}
	}
	if e.Action != ActionRead {
		return []string{http.MethodPost + " " + e.Path}
	}
	out := []string{http.MethodGet + " " + e.Path}
	if len(PathParams(e.Path)) == 0 {
		out = append(out, http.MethodGet+" "+e.Path+"/{"+RestParam+"...}")
	}
	return out
}

// reservedConflict reports whether pattern conflicts, as a net/http
// pattern, with a reserved route.
func reservedConflict(pattern string) error {
	mux := http.NewServeMux()
	for _, rt := range reservedRoutes {
		if err := register(mux, rt); err != nil {
			return err
		}
	}
	return register(mux, pattern)
}

// pathShape checks one path's shape and reports every problem with it.
func (v *validator) pathShape(p string) bool {
	return v.pathShapeOf(p, p)
}

// pathShapeOf is pathShape, reporting each problem as who's.
func (v *validator) pathShapeOf(who, p string) bool {
	if p == "" {
		v.add(who, RulePath, "path is required")
		return false
	}
	ok := true
	if !pathShape.MatchString(p) {
		v.add(who, RulePath, "must match %s", pathShape)
		ok = false
	}
	if strings.Contains(p, "..") {
		v.add(who, RulePath, "must not contain ..")
		ok = false
	}
	if !strings.HasPrefix(p, "/") {
		return false
	}
	params := map[string]bool{}
	for _, seg := range strings.Split(p[1:], "/") {
		if seg == "" {
			v.add(who, RulePath, "has an empty segment")
			ok = false
			continue
		}
		if !strings.ContainsAny(seg, "{}") {
			continue
		}
		m := paramSegment.FindStringSubmatch(seg)
		if m == nil {
			v.add(who, RulePath, "segment %q: a parameter must be a full segment {name}, name matching \\w+", seg)
			ok = false
			continue
		}
		if params[m[1]] {
			v.add(who, RulePath, "parameter {%s} appears twice", m[1])
			ok = false
		}
		params[m[1]] = true
	}
	return ok
}

// reservedPath returns the reserved path p is, or falls under, or "".
func reservedPath(p string) string {
	for _, r := range []string{HealthPath, OpenAPIPath} {
		if p == r || strings.HasPrefix(p, r+"/") {
			return r
		}
	}
	return ""
}

// register adds a pattern to mux, turning the panic net/http raises for a
// bad or conflicting pattern into an error.
func register(mux *http.ServeMux, pattern string) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%v", r)
		}
	}()
	mux.HandleFunc(pattern, func(http.ResponseWriter, *http.Request) {})
	return nil
}

// WaitIDPattern is the default pattern of a path parameter a reply
// endpoint uses in reply.to, since wait ids contain dots.
const WaitIDPattern = `[A-Za-z0-9._-]{1,128}`

// RunIDPattern is the default pattern of a path parameter a status
// endpoint uses in status.run, since run ids contain dots.
const RunIDPattern = `[A-Za-z0-9._-]{1,128}`

// eventNameRE is decree's event-name pattern, which a literal reply.event
// must match.
var eventNameRE = regexp.MustCompile(`^[a-z][a-z0-9_]*(\.[a-z0-9_]+)*$`)

// placeholderUses reports whether s holds the placeholder {{name}}.
func placeholderUses(s, name string) bool {
	for _, m := range placeholderRE.FindAllStringSubmatch(s, -1) {
		if m[1] == name {
			return true
		}
	}
	return false
}

// endpoint runs steps 2–5 for one endpoint: steps 4 and 5 apply to emit
// endpoints only.
func (v *validator) endpoint(e Endpoint) {
	params := map[string]bool{}
	for _, name := range PathParams(e.Path) {
		params[name] = true
	}

	// Step 2: patterns.
	for _, name := range sortedKeys(e.Patterns) {
		if !params[name] {
			v.add(e.Path, RulePatterns, "%q is not a parameter of the path", name)
		}
		if _, err := regexp.Compile(`^(?:` + e.Patterns[name] + `)$`); err != nil {
			v.add(e.Path, RulePatterns, "%q does not compile: %v", name, err)
		}
	}

	switch e.Action {
	case ActionEmit:
		v.emitEndpoint(e, params)
	case ActionReply:
		v.replyEndpoint(e, params)
	case ActionRead:
		v.readEndpoint(e, params)
	case ActionStatus:
		v.statusEndpoint(e, params)
	case "event":
		v.add(e.Path, RuleConfig, "action: event is now action: reply, which runs decree reply; use action: reply")
	default:
		v.add(e.Path, RuleConfig, "action: %q is not emit, reply, read or status", e.Action)
	}
}

// statusEndpoint checks a status endpoint: status.run is set, its
// placeholders are parameters of the path and every parameter is used.
// It takes no body, and none of the other actions' keys.
func (v *validator) statusEndpoint(e Endpoint, params map[string]bool) {
	v.statusExclusive(e)
	if e.Body != "" {
		v.add(e.Path, RuleConfig, "body is not allowed with action: status, which answers GET and HEAD")
	}
	if e.Status == nil {
		v.add(e.Path, RuleConfig, "action: status requires status: { run: '{{id}}' }")
		return
	}
	if e.Status.Run == "" {
		v.add(e.Path, RuleConfig, "status.run is required with action: status")
	}
	used := map[string]bool{}
	for _, m := range placeholderRE.FindAllStringSubmatch(e.Status.Run, -1) {
		if !params[m[1]] {
			v.add(e.Path, RulePlaceholders, "status.run: {{%s}} is not a parameter of the path", m[1])
		}
		used[m[1]] = true
	}
	for _, name := range PathParams(e.Path) {
		if !used[name] {
			v.add(e.Path, RulePlaceholders, "parameter {%s} is not used in status.run", name)
		}
	}
}

// statusExclusive reports the keys of the other actions on a status
// endpoint.
func (v *validator) statusExclusive(e Endpoint) {
	name := e.Name()
	if e.Message != nil {
		v.add(name, RuleConfig, "message is not allowed with action: status, which queues nothing")
	}
	if e.Reply != nil {
		v.add(name, RuleConfig, "reply is not allowed with action: status, which replies to nothing")
	}
	if e.Read != nil {
		v.add(name, RuleConfig, "read is not allowed with action: status; serving a machine's state/ is action: read")
	}
}

// replyEndpoint checks the shape of a reply endpoint. Which runs are
// waiting changes over time, so nothing else is checked at startup.
func (v *validator) replyEndpoint(e Endpoint, params map[string]bool) {
	if e.Status != nil {
		v.add(e.Path, RuleConfig, "status is not allowed with action: reply; a run's status is action: status")
	}
	if e.Message != nil {
		v.add(e.Path, RuleConfig, "message is not allowed with action: reply, which sends reply: { to, event }; an endpoint that queues a message is action: emit (the default)")
	}
	if e.Reply == nil {
		v.add(e.Path, RuleConfig, "action: reply requires reply: { to: '{{wait_id}}', event: <event> }")
		return
	}
	used := map[string]bool{}
	for _, f := range []struct{ key, value string }{{"reply.to", e.Reply.To}, {"reply.event", e.Reply.Event}} {
		if f.value == "" {
			v.add(e.Path, RuleConfig, "%s is required with action: reply", f.key)
			continue
		}
		for _, m := range placeholderRE.FindAllStringSubmatch(f.value, -1) {
			if !params[m[1]] {
				v.add(e.Path, RulePlaceholders, "%s: {{%s}} is not a parameter of the path", f.key, m[1])
			}
			used[m[1]] = true
		}
	}
	if ev := e.Reply.Event; ev != "" && !placeholderRE.MatchString(ev) && !eventNameRE.MatchString(ev) {
		v.add(e.Path, RuleConfig, "reply.event %q does not match decree's event-name pattern %s", ev, eventNameRE)
	}
	for _, name := range PathParams(e.Path) {
		if !used[name] {
			v.add(e.Path, RulePlaceholders, "parameter {%s} is not used in reply", name)
		}
	}
}

// segmentRE is the shape of one segment of read.path and of a path asked
// of a read endpoint; a segment must not start with a dot either.
var segmentRE = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

// ValidSegment reports whether s is a segment a read endpoint serves: it
// matches [A-Za-z0-9._-]+ and does not start with a dot, so it is never
// . or .. and never names a hidden file.
func ValidSegment(s string) bool {
	return segmentRE.MatchString(s) && !strings.HasPrefix(s, ".")
}

// readEndpoint checks a read endpoint: its shape, read.machine (step 4)
// and the placeholders of read.path (step 3). read.path need not exist,
// since state is written over time.
func (v *validator) readEndpoint(e Endpoint, params map[string]bool) {
	if e.Message != nil {
		v.add(e.Path, RuleConfig, "message is not allowed with action: read, which serves files and queues nothing")
	}
	if e.Reply != nil {
		v.add(e.Path, RuleConfig, "reply is not allowed with action: read, which serves files and replies to nothing")
	}
	if e.Body != "" {
		v.add(e.Path, RuleConfig, "body is not allowed with action: read, which answers GET and HEAD")
	}
	if e.Status != nil {
		v.add(e.Path, RuleConfig, "status is not allowed with action: read; a run's status is action: status")
	}
	if e.Read == nil {
		v.add(e.Path, RuleMachine, "action: read requires read: { machine, path }")
		return
	}

	// Step 3: placeholders, and the shape of read.path.
	used := map[string]bool{}
	if p := e.Read.Path; p != "" {
		if strings.HasPrefix(p, "/") {
			v.add(e.Path, RuleConfig, "read.path %q must be relative to the machine's state/ folder", p)
		}
		for _, seg := range strings.Split(strings.TrimPrefix(p, "/"), "/") {
			for _, m := range placeholderRE.FindAllStringSubmatch(seg, -1) {
				if !params[m[1]] {
					v.add(e.Path, RulePlaceholders, "read.path: {{%s}} is not a parameter of the path", m[1])
				}
				used[m[1]] = true
			}
			if !ValidSegment(placeholderRE.ReplaceAllString(seg, "x")) {
				v.add(e.Path, RuleConfig, "read.path segment %q must match %s and not start with a dot", seg, segmentRE)
			}
		}
	}
	for _, name := range PathParams(e.Path) {
		if !used[name] {
			v.add(e.Path, RulePlaceholders, "parameter {%s} is not used in read.path", name)
		}
	}

	// Step 4: machine. Its data does not matter: nothing is emitted.
	v.machine(e.Path, "read.machine", e.Read.Machine)
}

// emitEndpoint runs steps 3–5 for an emit endpoint.
func (v *validator) emitEndpoint(e Endpoint, params map[string]bool) {
	if e.Status != nil {
		v.add(e.Path, RuleConfig, "status is not allowed with action: emit; a run's status is action: status")
	}
	if e.Reply != nil {
		v.add(e.Path, RuleConfig, "reply is not allowed with action: emit, which queues message: { machine, params }; an endpoint that replies to a waiting run is action: reply")
	}
	if e.Message == nil {
		v.add(e.Path, RuleMachine, "action: emit requires message: { machine, params }")
		return
	}

	// Step 3: placeholders.
	used := map[string]bool{}
	for _, p := range e.Message.Params {
		if strings.Contains(p.Key, "{{") {
			v.add(e.Path, RulePlaceholders, "params key %q: placeholders appear only in string values", p.Key)
		}
		if p.Value.Kind != yaml.ScalarNode {
			v.add(e.Path, RulePlaceholders, "params.%s: must be a string, int or bool, not a %s", p.Key, kindName(p.Value))
			continue
		}
		if p.Value.Tag != "!!str" {
			continue
		}
		for _, m := range placeholderRE.FindAllStringSubmatch(p.Value.Value, -1) {
			if !params[m[1]] {
				v.add(e.Path, RulePlaceholders, "params.%s: {{%s}} is not a parameter of the path", p.Key, m[1])
			}
			used[m[1]] = true
		}
	}
	for _, name := range PathParams(e.Path) {
		if !used[name] {
			v.add(e.Path, RulePlaceholders, "parameter {%s} is not used in params", name)
		}
	}

	// Step 4: machine.
	md := v.machine(e.Path, "message.machine", e.Message.Machine)
	if md == nil {
		return
	}

	// Step 5: params against the machine's data.
	for _, p := range e.Message.Params {
		spec, ok := md.Data[p.Key]
		if !ok {
			v.add(e.Path, RuleParams, "params.%s: machine %s has no data %q", p.Key, e.Message.Machine, p.Key)
			continue
		}
		if p.Value.Kind != yaml.ScalarNode {
			continue // reported in step 3
		}
		if p.Value.Tag == "!!str" && placeholderRE.MatchString(p.Value.Value) {
			// Converted to the data's type per request (SPEC.md §4 step 6);
			// a value that does not convert is a 400.
			continue
		}
		got := scalarType(p.Value)
		if got != spec.Type && !(spec.Type == "number" && (got == "int" || got == "float")) {
			v.add(e.Path, RuleParams, "params.%s: %s is %s, the value is %s", p.Key, p.Key, spec.Type, got)
		}
	}
}

// machine is step 4 for the machine an endpoint names under key. It
// returns the machine's data, or nil when the machine is missing or
// unreadable (and reports why).
func (v *validator) machine(path, key, name string) *machineData {
	if name == "" {
		v.add(path, RuleMachine, "%s is required", key)
		return nil
	}
	if problem := machineNameProblem(name); problem != "" {
		v.add(path, RuleMachine, "%s %q%s", key, name, problem)
		return nil
	}
	md, ok := v.machines[name]
	if !ok {
		md = loadMachine(v.c.ProjectDir, name)
		v.machines[name] = md
	}
	if md.err != "" {
		v.add(path, md.rule, "%s", md.err)
		return nil
	}
	return md
}

// machineNameProblem is why name cannot name a machine's folder, as it
// follows the name in an error, or "".
func machineNameProblem(name string) string {
	switch {
	case name == "":
		return " is empty"
	case strings.Contains(name, "{{"):
		return ": a placeholder is not allowed in the machine"
	case strings.ContainsAny(name, `/\`) || strings.HasPrefix(name, "."):
		return " is not a machine name"
	}
	return ""
}

// DataSpec is one entry of a machine's data.
type DataSpec struct {
	// Type is string, int, number or bool.
	Type string `yaml:"type"`
	// Description says what the entry is for; "" when it has none.
	Description string `yaml:"description"`
}

type machineData struct {
	Description string
	Data        map[string]DataSpec
	// rule and err are set when the machine cannot be used.
	rule, err string
}

// MachineFile is the file of a machine in a project.
func MachineFile(projectDir, machine string) string {
	return filepath.Join(projectDir, ".decree", "machines", machine, "machine.yml")
}

func loadMachine(projectDir, name string) *machineData {
	file := MachineFile(projectDir, name)
	raw, err := os.ReadFile(file)
	if err != nil {
		if os.IsNotExist(err) {
			return &machineData{rule: RuleMachine, err: fmt.Sprintf("machine %s: no file %s", name, file)}
		}
		return &machineData{rule: RuleMachine, err: fmt.Sprintf("machine %s: %v", name, err)}
	}
	var doc struct {
		Description string              `yaml:"description"`
		Data        map[string]DataSpec `yaml:"data"`
	}
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return &machineData{rule: RuleParams, err: fmt.Sprintf("machine %s: cannot read its data: %v", name, err)}
	}
	return &machineData{Description: strings.TrimSpace(doc.Description), Data: doc.Data}
}

// Machine is what a machine.yml says of its machine, for a caller that
// describes it.
type Machine struct {
	// Description is the machine's description; "" when it has none.
	Description string
	// Data are the entries of the machine's data.
	Data map[string]DataSpec
}

// LoadMachine reads a machine's machine.yml in the project.
func LoadMachine(projectDir, machine string) (*Machine, error) {
	md := loadMachine(projectDir, machine)
	if md.err != "" {
		return nil, errors.New(md.err)
	}
	return &Machine{Description: md.Description, Data: md.Data}, nil
}

// MachineTypes returns the type of each entry of a machine's data, as its
// machine.yml in the project gives it: string, int, number or bool.
func MachineTypes(projectDir, machine string) (map[string]string, error) {
	md := loadMachine(projectDir, machine)
	if md.err != "" {
		return nil, errors.New(md.err)
	}
	out := make(map[string]string, len(md.Data))
	for k, d := range md.Data {
		out[k] = d.Type
	}
	return out, nil
}

// scalarType names the decree type of a YAML scalar.
func scalarType(n *yaml.Node) string {
	switch n.Tag {
	case "!!str":
		return "string"
	case "!!int":
		return "int"
	case "!!bool":
		return "bool"
	case "!!null":
		return "null"
	case "!!float":
		return "float"
	}
	return n.Tag
}

func kindName(n *yaml.Node) string {
	switch n.Kind {
	case yaml.MappingNode:
		return "mapping"
	case yaml.SequenceNode:
		return "sequence"
	case yaml.AliasNode:
		return "alias"
	}
	return "non-scalar"
}

// secrets is step 6: every referenced variable is set, non-blank and long
// enough. The default secret is referenced by the endpoints without their
// own.
func (v *validator) secrets() {
	users := map[string][]string{}
	var order []string
	use := func(env, who string) {
		if _, ok := users[env]; !ok {
			order = append(order, env)
		}
		users[env] = append(users[env], who)
	}
	for _, e := range v.c.Endpoints {
		if e.NATS != nil {
			continue // NATS endpoints take no bearer secret
		}
		env := e.EffectiveSecretEnv(v.c)
		if env == "" {
			v.add(e.Path, RuleSecrets, "no secret_env, and the top-level secret_env is empty")
			continue
		}
		use(env, e.Path)
	}
	if m := v.c.MCP; m != nil {
		if m.SecretEnv == "" {
			v.add(MCPName, RuleSecrets, "secret_env is empty")
		} else {
			use(m.SecretEnv, MCPName)
		}
	}
	if n := v.c.NATS; n != nil {
		for _, f := range []struct{ key, env string }{{"nats.creds_env", n.CredsEnv}, {"nats.nkey_env", n.NkeyEnv}} {
			if f.env == "" {
				continue
			}
			val, set := os.LookupEnv(f.env)
			switch {
			case !set:
				v.add("", RuleSecrets, "%s: %s is not set", f.key, f.env)
			case strings.TrimSpace(val) == "":
				v.add("", RuleSecrets, "%s: %s is blank", f.key, f.env)
			}
		}
	}
	for _, env := range order {
		val, set := os.LookupEnv(env)
		var problem string
		switch {
		case !set:
			problem = "is not set"
		case strings.TrimSpace(val) == "":
			problem = "is blank"
		case len(val) < MinSecretLen:
			problem = fmt.Sprintf("is %d characters, at least %d are required", len(val), MinSecretLen)
		default:
			continue
		}
		for _, who := range users[env] {
			v.add(who, RuleSecrets, "%s %s", env, problem)
		}
	}
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// ConvertParam is a param's text as the JSON value of typ, the type the
// machine's data gives it, as `decree emit --param` converts it: an int
// parses as a 64-bit decimal, a number as an int or else a finite float, a
// bool as true or false; a string, or a param the machine does not type,
// stays a string. ok is false when text does not convert.
func ConvertParam(typ, text string) (v any, ok bool) {
	switch typ {
	case "int":
		i, err := strconv.ParseInt(text, 10, 64)
		return i, err == nil
	case "number":
		if i, err := strconv.ParseInt(text, 10, 64); err == nil {
			return i, true
		}
		f, err := strconv.ParseFloat(text, 64)
		if err != nil || math.IsInf(f, 0) || math.IsNaN(f) {
			return nil, false
		}
		return f, true
	case "bool":
		switch text {
		case "true":
			return true, true
		case "false":
			return false, true
		}
		return nil, false
	}
	return text, true
}

// Substitute replaces each {{name}} placeholder in s with values[name], in
// one pass: a substituted value is never expanded again.
func Substitute(s string, values map[string]string) string {
	return placeholderRE.ReplaceAllStringFunc(s, func(m string) string {
		return values[m[2:len(m)-2]]
	})
}

// ParamText is the text of a validated `params` value as decree's
// `--param <key>=<value>` takes it: a string as written, an int in
// decimal, a float as Go's shortest form and a bool as true or false.
// template is whether it holds placeholders. ConvertParam turns it into
// the value of its data's type.
func ParamText(n *yaml.Node) (text string, template bool, err error) {
	if n.Kind != yaml.ScalarNode {
		return "", false, fmt.Errorf("not a scalar")
	}
	switch n.Tag {
	case "!!str":
		return n.Value, placeholderRE.MatchString(n.Value), nil
	case "!!int":
		var i int64
		if err := n.Decode(&i); err != nil {
			return "", false, err
		}
		return strconv.FormatInt(i, 10), false, nil
	case "!!bool":
		var b bool
		if err := n.Decode(&b); err != nil {
			return "", false, err
		}
		return strconv.FormatBool(b), false, nil
	case "!!float":
		var f float64
		if err := n.Decode(&f); err != nil {
			return "", false, err
		}
		return strconv.FormatFloat(f, 'g', -1, 64), false, nil
	}
	return "", false, fmt.Errorf("a %s value is not a string, int, number or bool", scalarType(n))
}
