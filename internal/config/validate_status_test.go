package config_test

import (
	"os"
	"testing"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/decreetest"
)

// TestValidateStatus covers the rules of a status endpoint over HTTP:
// status.run and its placeholders, and the keys it forbids.
func TestValidateStatus(t *testing.T) {
	cases := []struct {
		name, body string
		want       []want
	}{
		{name: "run by id", body: `endpoints:
  - path: /runs/{id}
    action: status
    patterns: { id: '[0-9]{8}T[0-9]{6}\.[0-9]{6}Z-[0-9a-f]{6}' }
    status: { run: "{{id}}" }
`},
		{name: "default pattern", body: `endpoints:
  - path: /runs/{id}
    action: status
    secret_env: STATUS_SECRET
    status: { run: "{{id}}" }
`},
		{name: "status required", body: `endpoints:
  - path: /runs/{id}
    action: status
`, want: []want{{"/runs/{id}", config.RuleConfig, "action: status requires status"}}},
		{name: "run required, parameter unused", body: `endpoints:
  - path: /runs/{id}
    action: status
    status: { run: "" }
`, want: []want{
			{"/runs/{id}", config.RuleConfig, "status.run is required"},
			{"/runs/{id}", config.RulePlaceholders, "parameter {id} is not used in status.run"},
		}},
		{name: "unknown placeholder", body: `endpoints:
  - path: /runs
    action: status
    status: { run: "{{id}}" }
`, want: []want{{"/runs", config.RulePlaceholders, "status.run: {{id}} is not a parameter of the path"}}},
		{name: "body and other actions' keys", body: `endpoints:
  - path: /runs/{id}
    action: status
    body: none
    message: { machine: notify }
    reply: { to: x, event: approve }
    read: { machine: notify }
    status: { run: "{{id}}" }
`, want: []want{
			{"/runs/{id}", config.RuleConfig, "body is not allowed with action: status"},
			{"/runs/{id}", config.RuleConfig, "message is not allowed with action: status"},
			{"/runs/{id}", config.RuleConfig, "reply is not allowed with action: status"},
			{"/runs/{id}", config.RuleConfig, "read is not allowed with action: status"},
		}},
		{name: "status on an emit endpoint", body: `endpoints:
  - path: /a
    message: { machine: notify }
    status: { run: x }
`, want: []want{{"/a", config.RuleConfig, "status is not allowed with action: emit"}}},
		{name: "conflicts with a read endpoint", body: `endpoints:
  - path: /runs/{id}
    action: status
    status: { run: "{{id}}" }
  - path: /runs/{name}
    action: read
    read: { machine: notify, path: "{{name}}" }
`, want: []want{{"/runs/{name}", config.RulePath, "conflicts with another endpoint"}}},
		{name: "secret missing", body: `endpoints:
  - path: /runs/{id}
    action: status
    secret_env: NOPE_SECRET
    status: { run: "{{id}}" }
`, want: []want{{"/runs/{id}", config.RuleSecrets, "NOPE_SECRET is not set"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("DECREE_GO_SECRET", goodSecret)
			t.Setenv("STATUS_SECRET", goodSecret)
			c := load(t, newProject(t), decreetest.New(t), tc.body)
			matchErrors(t, config.Validate(c, config.Options{}), tc.want)
		})
	}
}

func TestStatusEndpointShape(t *testing.T) {
	t.Setenv("DECREE_GO_SECRET", goodSecret)
	c := load(t, newProject(t), decreetest.New(t), `endpoints:
  - path: /runs/{id}
    action: status
    status: { run: "{{id}}" }
`)
	e := c.Endpoints[0]
	if e.Body != "" {
		t.Errorf("Body = %q; a status endpoint takes none", e.Body)
	}
	if got := e.Routes(); len(got) != 1 || got[0] != "GET /runs/{id}" {
		t.Errorf("Routes = %v", got)
	}
	if got := e.ParamPattern("id"); got != config.RunIDPattern {
		t.Errorf("ParamPattern(id) = %q, want the run-id pattern", got)
	}
}

// natsRequests is a valid NATS-only config of a status and a read
// endpoint answering requests.
const natsRequests = `nats:
  url: nats://127.0.0.1:4222
endpoints:
  - nats: { subject: decree.runs.get }
    action: status
  - nats: { subject: decree.read.leases }
    action: read
    read: { machine: notify, path: status/leases }
`

func TestNATSRequestsValid(t *testing.T) {
	t.Setenv("DECREE_GO_SECRET", "")
	os.Unsetenv("DECREE_GO_SECRET")
	c := load(t, newProject(t), decreetest.New(t), natsRequests)
	if errs := config.Validate(c, config.Options{}); errs != nil {
		t.Fatalf("valid NATS request config rejected:\n%v", errs)
	}
	for i, name := range []string{"nats:decree.runs.get", "nats:decree.read.leases"} {
		e := c.Endpoints[i]
		if got := e.Name(); got != name {
			t.Errorf("endpoint %d: Name = %q, want %q", i, got, name)
		}
		if !e.IsNATSRequest() || !e.NATS.IsRequest() {
			t.Errorf("endpoint %d is not a NATS request endpoint", i)
		}
	}
	if got := c.EmitMachines(); len(got) != 0 {
		t.Errorf("EmitMachines = %v, want none", got)
	}
}

func TestNATSRequestRules(t *testing.T) {
	const head = "nats: { url: nats://h:4222 }\nendpoints:\n"
	cases := []struct {
		name string
		body string
		want []want
	}{
		{name: "status with a stream and consumer", body: head + "  - nats: { stream: S, consumer: c, subject: a }\n    action: status\n",
			want: []want{{"nats:S/c", config.RuleNATS, "nats.stream and nats.consumer are not allowed with action: status"}}},
		{name: "read with a stream", body: head + "  - nats: { stream: S, subject: a }\n    action: read\n    read: { machine: notify }\n",
			want: []want{{"nats:S/", config.RuleNATS, "nats.stream and nats.consumer are not allowed with action: read"}}},
		{name: "dead letter", body: head + "  - nats: { subject: a, dead_letter: b }\n    action: status\n",
			want: []want{{"nats:/", config.RuleNATS, "nats.dead_letter is not allowed"}}},
		{name: "wildcard subjects", body: head + "  - nats: { subject: decree.runs.* }\n    action: status\n  - nats: { subject: decree.read.> }\n    action: read\n    read: { machine: notify }\n",
			want: []want{{"nats:decree.runs.*", config.RuleNATS, "nats.subject holds a wildcard"}, {"nats:decree.read.>", config.RuleNATS, "nats.subject holds a wildcard"}}},
		{name: "subject required", body: head + "  - nats: { }\n    action: status\n",
			want: []want{{"nats:/", config.RuleNATS, "nats.subject is required"}}},
		{name: "duplicate subject", body: head + "  - nats: { subject: a }\n    action: status\n  - nats: { subject: a }\n    action: read\n    read: { machine: notify }\n",
			want: []want{{"nats:a", config.RuleNATS, "duplicate subject"}}},
		{name: "status with status, message", body: head + "  - nats: { subject: a }\n    action: status\n    status: { run: x }\n    message: { machine: notify }\n",
			want: []want{{"nats:a", config.RuleNATS, "status is not allowed with nats"}, {"nats:a", config.RuleConfig, "message is not allowed with action: status"}}},
		{name: "read without read", body: head + "  - nats: { subject: a }\n    action: read\n",
			want: []want{{"nats:a", config.RuleMachine, "action: read requires read"}}},
		{name: "read with placeholders and a bad segment", body: head + "  - nats: { subject: a }\n    action: read\n    read: { machine: notify, path: '{{x}}/.env' }\n",
			want: []want{{"nats:a", config.RulePlaceholders, "a NATS endpoint has no path parameters"}, {"nats:a", config.RuleConfig, `read.path segment ".env"`}}},
		{name: "read of a missing machine", body: head + "  - nats: { subject: a }\n    action: read\n    read: { machine: gpu_lease }\n",
			want: []want{{"nats:a", config.RuleMachine, "machine gpu_lease: no file"}}},
		{name: "emit without stream or consumer", body: head + "  - nats: { subject: a }\n    message: { machine: notify }\n",
			want: []want{{"nats:a", config.RuleNATS, "nats.stream is required"}, {"nats:a", config.RuleNATS, "nats.consumer is required"}}},
		{name: "reply without stream or consumer", body: head + "  - nats: { subject: a }\n    action: reply\n",
			want: []want{{"nats:a", config.RuleNATS, "nats.stream is required"}, {"nats:a", config.RuleNATS, "nats.consumer is required"}}},
		{name: "unknown action", body: head + "  - nats: { subject: a }\n    action: answer\n",
			want: []want{{"nats:a", config.RuleNATS, "nats.stream is required"}, {"nats:a", config.RuleNATS, "nats.consumer is required"}, {"nats:a", config.RuleConfig, `action: "answer" is not emit, reply, read or status`}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("DECREE_GO_SECRET", goodSecret)
			c := load(t, newProject(t), decreetest.New(t), tc.body)
			matchErrors(t, config.Validate(c, config.Options{}), tc.want)
		})
	}
}
