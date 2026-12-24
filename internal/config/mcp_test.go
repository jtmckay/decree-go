package config_test

import (
	"slices"
	"testing"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/decreetest"
)

func TestMCPDefaults(t *testing.T) {
	t.Setenv("DECREE_GO_SECRET", goodSecret)
	t.Setenv("DECREE_GO_MCP_SECRET", goodSecret)
	c := load(t, newProject(t), decreetest.New(t), "mcp: {}\nendpoints:\n  - path: /notify\n    message: { machine: notify }\n")
	if c.MCP == nil {
		t.Fatal("mcp: {} left MCP nil")
	}
	if c.MCP.Path != config.DefaultMCPPath || c.MCP.SecretEnv != config.DefaultMCPSecretEnv || len(c.MCP.ReplyMachines) != 0 {
		t.Errorf("MCP = %+v, want the defaults and no reply machines", *c.MCP)
	}
	if errs := config.Validate(c, config.Options{}); errs != nil {
		t.Fatalf("valid config rejected:\n%v", errs)
	}
	c = load(t, newProject(t), decreetest.New(t), "endpoints:\n  - path: /notify\n    message: { machine: notify }\n")
	if c.MCP != nil {
		t.Errorf("MCP = %+v without an mcp: block", *c.MCP)
	}
}

func TestMCPToolName(t *testing.T) {
	for path, want := range map[string]string{
		"/notify":                "notify",
		"/notify/{title}":        "notify__title",
		"/comfy/{type}/{name}":   "comfy__type___name",
		"/a.b/c-d_e":             "a_b_c-d_e",
		"/{x}":                   "x",
		"/hooks/v1.2/{event_id}": "hooks_v1_2__event_id",
	} {
		if got := config.MCPToolName(path); got != want {
			t.Errorf("MCPToolName(%q) = %q, want %q", path, got, want)
		}
	}
}

func TestValidateMCP(t *testing.T) {
	const emit = "  - path: /notify\n    mcp: true\n    message: { machine: notify }\n"
	cases := []struct {
		name, body string
		want       []want
	}{
		{name: "valid", body: "mcp: { path: /agents/mcp, secret_env: MCP_SECRET, reply_machines: [notify] }\nendpoints:\n" + emit},
		{name: "secret not set", body: "mcp: { secret_env: NOPE_SECRET }\nendpoints:\n" + emit,
			want: []want{{"mcp", config.RuleSecrets, "NOPE_SECRET is not set"}}},
		{name: "path shape", body: "mcp: { path: mcp }\nendpoints:\n" + emit,
			want: []want{{"mcp", config.RulePath, "must match"}}},
		{name: "path with a parameter", body: "mcp: { path: '/mcp/{x}' }\nendpoints:\n" + emit,
			want: []want{{"mcp", config.RuleMCP, "takes no {name} parameters"}}},
		{name: "reserved path", body: "mcp: { path: /healthz }\nendpoints:\n" + emit,
			want: []want{{"mcp", config.RuleMCP, "is under /healthz, which is reserved"}, {"mcp", config.RuleMCP, "conflicts with a reserved path"}}},
		{name: "an endpoint's path", body: "mcp: { path: /notify }\nendpoints:\n" + emit,
			want: []want{{"mcp", config.RuleMCP, "conflicts with an endpoint"}}},
		{name: "unknown reply machine, named twice", body: "mcp: { reply_machines: [review, notify, notify] }\nendpoints:\n" + emit,
			want: []want{{"mcp", config.RuleMachine, "machine review: no file"}, {"mcp", config.RuleMCP, "reply_machines: notify is named twice"}}},
		{name: "two endpoints, one tool name", body: "mcp: {}\nendpoints:\n" + emit + "  - path: /notify/\n    mcp: true\n    message: { machine: notify }\n",
			want: []want{{"mcp", config.RuleMCP, "endpoint /notify and endpoint /notify/ have the same tool name, notify"}, {"/notify/", config.RulePath, "empty segment"}}},
		{name: "an endpoint named like run_status", body: "mcp: {}\nendpoints:\n  - path: /run_status\n    mcp: true\n    message: { machine: notify }\n",
			want: []want{{"mcp", config.RuleMCP, "the run_status tool and endpoint /run_status have the same tool name, run_status"}}},
		{name: "an endpoint named like a reply tool", body: "mcp: { reply_machines: [notify] }\nendpoints:\n  - path: /reply/notify\n    mcp: true\n    message: { machine: notify }\n",
			want: []want{{"mcp", config.RuleMCP, "endpoint /reply/notify and reply_machines notify have the same tool name, reply_notify"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("DECREE_GO_SECRET", goodSecret)
			t.Setenv("DECREE_GO_MCP_SECRET", goodSecret)
			t.Setenv("MCP_SECRET", goodSecret)
			c := load(t, newProject(t), decreetest.New(t), tc.body)
			matchErrors(t, config.Validate(c, config.Options{}), tc.want)
		})
	}
}

// TestMCPEndpoints: an HTTP emit or read endpoint is a tool only with
// mcp: true, whatever its secret_env.
func TestMCPEndpoints(t *testing.T) {
	t.Setenv("DECREE_GO_SECRET", goodSecret)
	c := load(t, newProject(t), decreetest.New(t), `nats: { url: nats://h:4222 }
endpoints:
  - path: /notify
    message: { machine: notify }
  - path: /offered
    mcp: true
    message: { machine: notify }
  - path: /hidden
    mcp: false
    message: { machine: notify }
  - path: /own
    secret_env: DECREE_GO_SECRET
    message: { machine: notify }
  - path: /own/offered
    secret_env: DECREE_GO_SECRET
    mcp: true
    message: { machine: notify }
  - path: /state
    action: read
    read: { machine: notify }
  - path: /state/offered
    action: read
    mcp: true
    read: { machine: notify }
  - path: /state/own
    action: read
    secret_env: DECREE_GO_SECRET
    read: { machine: notify }
  - path: /approve/{id}
    action: reply
    reply: { to: "{{id}}", event: approve }
  - path: /runs/{id}
    action: status
    status: { run: "{{id}}" }
  - nats: { stream: S, consumer: c, subject: a }
    message: { machine: notify }
`)
	var got []string
	for _, e := range c.MCPEndpoints() {
		got = append(got, e.Path)
	}
	if want := []string{"/offered", "/own/offered", "/state/offered"}; !slices.Equal(got, want) {
		t.Errorf("MCPEndpoints = %v, want %v", got, want)
	}
}

// TestValidateEndpointKeys: max_body_bytes and mcp only where they mean
// something.
func TestValidateEndpointKeys(t *testing.T) {
	const nats = "nats: { url: 'nats://h:4222' }\n"
	for _, tc := range []struct {
		name, body string
		want       []want
	}{
		{name: "valid", body: "endpoints:\n  - { path: /a, max_body_bytes: 1048576, mcp: false, message: { machine: notify } }\n  - { path: '/r/{id}', action: reply, max_body_bytes: 9, reply: { to: '{{id}}', event: approve } }\n"},
		{name: "zero", body: "endpoints:\n  - { path: /a, max_body_bytes: 0, message: { machine: notify } }\n",
			want: []want{{"/a", config.RuleConfig, "max_body_bytes: must be positive"}}},
		{name: "more than decree's socket takes", body: "endpoints:\n  - { path: /a, max_body_bytes: 16777217, message: { machine: notify } }\n",
			want: []want{{"/a", config.RuleConfig, "must be at most 16777216"}}},
		{name: "read", body: "endpoints:\n  - { path: /a, action: read, max_body_bytes: 9, read: { machine: notify } }\n",
			want: []want{{"/a", config.RuleConfig, "max_body_bytes is not allowed with action: read"}}},
		{name: "reply and status", body: "endpoints:\n  - { path: '/a/{id}', action: reply, mcp: true, reply: { to: '{{id}}', event: approve } }\n  - { path: '/b/{id}', action: status, mcp: false, status: { run: '{{id}}' } }\n",
			want: []want{{"/a/{id}", config.RuleConfig, "mcp.reply_machines"}, {"/b/{id}", config.RuleConfig, "always offers run_status"}}},
		{name: "nats", body: nats + "endpoints:\n  - { mcp: true, max_body_bytes: 9, nats: { stream: S, consumer: c, subject: a }, message: { machine: notify } }\n",
			want: []want{{"nats:S/c", config.RuleConfig, "mcp is not allowed with nats"}, {"nats:S/c", config.RuleConfig, "max_body_bytes is not allowed with nats"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("DECREE_GO_SECRET", goodSecret)
			c := load(t, newProject(t), decreetest.New(t), tc.body)
			matchErrors(t, config.Validate(c, config.Options{}), tc.want)
		})
	}
}
