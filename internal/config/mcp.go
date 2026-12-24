package config

import (
	"net/http"
	"regexp"
	"strings"
)

// RuleMCP is the Rule of an error in the mcp: block (SPEC.md §17).
const RuleMCP = "mcp"

// MCPName names the mcp: block in errors, as a path names an endpoint.
const MCPName = "mcp"

// MCP tool names (SPEC.md §17).
const (
	// MCPRunStatusTool is the tool that answers one run's status.
	MCPRunStatusTool = "run_status"
	// MCPReplyToolPrefix opens the name of each reply tool:
	// reply_<machine>.
	MCPReplyToolPrefix = "reply_"
	// maxMCPToolName is the longest tool name MCP allows.
	maxMCPToolName = 128
)

// mcpToolNameRE is what an MCP tool name may hold.
var mcpToolNameRE = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// MCPToolName is the name of the MCP tool of the emit endpoint at path:
// the path with each character outside [A-Za-z0-9_-] (/, { and } among
// them) written as _, and _ trimmed from both ends. /notify/{title} is
// notify__title.
func MCPToolName(path string) string {
	var b strings.Builder
	for _, r := range path {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	return strings.Trim(b.String(), "_")
}

// MCPReplyToolName is the name of the reply tool of machine.
func MCPReplyToolName(machine string) string {
	return MCPReplyToolPrefix + machine
}

// Routes are the net/http patterns that serve the MCP endpoint: the
// Streamable HTTP transport's POST, GET and DELETE at its path.
func (m *MCP) Routes() []string {
	return []string{
		http.MethodPost + " " + m.Path,
		http.MethodGet + " " + m.Path,
		http.MethodDelete + " " + m.Path,
	}
}

// OfferedOverMCP reports whether the endpoint is an MCP tool: an HTTP emit
// or read endpoint whose mcp key is true. None is by default, whatever its
// secret_env. A NATS endpoint has no path, so no tool.
func (e Endpoint) OfferedOverMCP() bool {
	switch {
	case e.NATS != nil:
		return false
	case e.Action == ActionEmit && e.Message != nil, e.Action == ActionRead && e.Read != nil:
	default:
		return false
	}
	return e.MCP != nil && *e.MCP
}

// MCPEndpoints are the endpoints that are MCP tools, in config order.
func (c *Config) MCPEndpoints() []Endpoint {
	var out []Endpoint
	for _, e := range c.Endpoints {
		if e.OfferedOverMCP() {
			out = append(out, e)
		}
	}
	return out
}

// mcpKey checks the mcp key of an endpoint that can be no tool.
func (v *validator) mcpKey(e Endpoint) {
	if e.MCP == nil {
		return
	}
	switch {
	case e.NATS != nil:
		v.add(e.Name(), RuleConfig, "mcp is not allowed with nats: only an HTTP endpoint is an MCP tool")
	case e.Action == ActionReply:
		v.add(e.Path, RuleConfig, "mcp is not allowed with action: reply; the machines MCP may reply to are mcp.reply_machines")
	case e.Action == ActionStatus:
		v.add(e.Path, RuleConfig, "mcp is not allowed with action: status; MCP always offers run_status")
	}
}

// mcp checks the mcp: block: its path (step 1, with no parameters), its
// reply machines (step 4) and the names of its tools. Its secret is
// step 6.
func (v *validator) mcp(mux *http.ServeMux) {
	m := v.c.MCP
	if m == nil {
		return
	}
	pathOK := v.pathShapeOf(MCPName, m.Path)
	if pathOK && len(PathParams(m.Path)) > 0 {
		v.add(MCPName, RuleMCP, "path %s: takes no {name} parameters", m.Path)
		pathOK = false
	}
	if pathOK {
		if reserved := reservedPath(m.Path); reserved != "" {
			v.add(MCPName, RuleMCP, "path %s is under %s, which is reserved", m.Path, reserved)
		}
		for _, pattern := range m.Routes() {
			if err := reservedConflict(pattern); err != nil {
				v.add(MCPName, RuleMCP, "path %s conflicts with a reserved path: %v", m.Path, err)
				break
			}
			if err := register(mux, pattern); err != nil {
				v.add(MCPName, RuleMCP, "path %s conflicts with an endpoint: %v", m.Path, err)
				break
			}
		}
	}

	// Tool names: one per endpoint offered, run_status, and one per
	// reply machine, each unique.
	owner := map[string]string{MCPRunStatusTool: "the run_status tool"}
	claim := func(name, who string) {
		switch {
		case name == "":
			v.add(MCPName, RuleMCP, "%s: its tool name is empty", who)
		case len(name) > maxMCPToolName:
			v.add(MCPName, RuleMCP, "%s: its tool name %s is longer than %d characters", who, name, maxMCPToolName)
		case !mcpToolNameRE.MatchString(name):
			v.add(MCPName, RuleMCP, "%s: its tool name %q holds a character outside [A-Za-z0-9_-]", who, name)
		case owner[name] != "":
			v.add(MCPName, RuleMCP, "%s and %s have the same tool name, %s", owner[name], who, name)
		default:
			owner[name] = who
		}
	}
	for _, e := range v.c.MCPEndpoints() {
		claim(MCPToolName(e.Path), "endpoint "+e.Path)
	}
	seen := map[string]bool{}
	for _, machine := range m.ReplyMachines {
		if seen[machine] {
			v.add(MCPName, RuleMCP, "reply_machines: %s is named twice", machine)
			continue
		}
		seen[machine] = true
		if v.machine(MCPName, "reply_machines", machine) == nil {
			continue
		}
		claim(MCPReplyToolName(machine), "reply_machines "+machine)
	}
}
