package config_test

import (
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
	const emit = "  - path: /notify\n    message: { machine: notify }\n"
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
		{name: "two endpoints, one tool name", body: "mcp: {}\nendpoints:\n" + emit + "  - path: /notify/\n    message: { machine: notify }\n",
			want: []want{{"mcp", config.RuleMCP, "endpoint /notify and endpoint /notify/ have the same tool name, notify"}, {"/notify/", config.RulePath, "empty segment"}}},
		{name: "an endpoint named like run_status", body: "mcp: {}\nendpoints:\n  - path: /run_status\n    message: { machine: notify }\n",
			want: []want{{"mcp", config.RuleMCP, "the run_status tool and endpoint /run_status have the same tool name, run_status"}}},
		{name: "an endpoint named like a reply tool", body: "mcp: { reply_machines: [notify] }\nendpoints:\n  - path: /reply/notify\n    message: { machine: notify }\n",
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

// TestMCPEmitEndpoints: only HTTP emit endpoints are tools.
func TestMCPEmitEndpoints(t *testing.T) {
	t.Setenv("DECREE_GO_SECRET", goodSecret)
	c := load(t, newProject(t), decreetest.New(t), `nats: { url: nats://h:4222 }
endpoints:
  - path: /notify
    message: { machine: notify }
  - path: /approve/{id}
    action: reply
    reply: { to: "{{id}}", event: approve }
  - nats: { stream: S, consumer: c, subject: a }
    message: { machine: notify }
`)
	got := c.MCPEmitEndpoints()
	if len(got) != 1 || got[0].Path != "/notify" {
		t.Errorf("MCPEmitEndpoints = %+v, want /notify alone", got)
	}
}
