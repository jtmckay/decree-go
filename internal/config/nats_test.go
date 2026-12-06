package config_test

import (
	"os"
	"slices"
	"testing"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/decreetest"
)

// natsOK is a valid NATS-only config: an emit endpoint with a param from
// a subject token, and a reply endpoint on a concrete subject.
const natsOK = `nats:
  url: nats://127.0.0.1:4222
endpoints:
  - nats: { stream: ORDERS, consumer: decree-orders, subject: orders.*.created, dead_letter: orders.dead }
    action: emit
    message:
      machine: notify
      params:
        title: { from: subject_token, index: 1, pattern: '^[a-z]{2}-[a-z]+$' }
        priority: high
  - nats: { stream: REPLIES, consumer: decree-replies, subject: decree.reply.deploy }
    action: reply
`

func TestNATSValid(t *testing.T) {
	// A NATS-only config needs no bearer secret.
	t.Setenv("DECREE_GO_SECRET", "")
	os.Unsetenv("DECREE_GO_SECRET")
	c := load(t, newProject(t), decreetest.New(t), natsOK)
	if errs := config.Validate(c, config.Options{}); errs != nil {
		t.Fatalf("valid NATS config rejected:\n%v", errs)
	}
	if !c.HasNATSEndpoints() {
		t.Error("HasNATSEndpoints is false")
	}
	if got := c.EmitMachines(); !slices.Equal(got, []string{"notify"}) {
		t.Errorf("EmitMachines = %v", got)
	}
	src, err := c.Endpoints[0].Message.Params[0].Source()
	if err != nil || src == nil || src.Index != 1 || src.From != config.FromSubjectToken {
		t.Errorf("Source = %+v, %v", src, err)
	}
	if got := c.Endpoints[0].Name(); got != "nats:ORDERS/decree-orders" {
		t.Errorf("Name = %q", got)
	}
}

func TestNATSRules(t *testing.T) {
	const ep = "nats:S/c"
	emit := func(src, params string) string {
		return "nats: { url: nats://127.0.0.1:4222 }\nendpoints:\n  - nats: " + src + "\n    message: { machine: notify, params: " + params + " }\n"
	}
	cases := []struct {
		name string
		body string
		env  map[string]string
		want []want
	}{
		{name: "token param without pattern", body: emit("{ stream: S, consumer: c, subject: a.* }", "{ title: { from: subject_token, index: 1 } }"),
			want: []want{{ep, config.RuleNATS, "params.title: a param from a subject token must declare a pattern"}}},
		{name: "reply subject with a wildcard", body: "nats: { url: nats://h:4222 }\nendpoints:\n  - nats: { stream: S, consumer: c, subject: decree.reply.* }\n    action: reply\n",
			want: []want{{ep, config.RuleNATS, "nats.subject holds a wildcard"}}},
		{name: "reply subject with >", body: "nats: { url: nats://h:4222 }\nendpoints:\n  - nats: { stream: S, consumer: c, subject: decree.> }\n    action: reply\n",
			want: []want{{ep, config.RuleNATS, "nats.subject holds a wildcard"}}},
		{name: "no nats block", body: "endpoints:\n  - nats: { stream: S, consumer: c, subject: a }\n    message: { machine: notify }\n",
			want: []want{{"", config.RuleNATS, "needs the top-level nats: { url } block"}}},
		{name: "no url", body: "nats: { name: x }\nendpoints:\n  - nats: { stream: S, consumer: c, subject: a }\n    message: { machine: notify }\n",
			want: []want{{"", config.RuleNATS, "nats.url is required"}}},
		{name: "bad scheme", body: "nats: { url: 'http://h:1' }\nendpoints:\n  - nats: { stream: S, consumer: c, subject: a }\n    message: { machine: notify }\n",
			want: []want{{"", config.RuleNATS, `scheme "http"`}}},
		{name: "path, secret_env, patterns and body", body: "nats: { url: nats://h:4222 }\nendpoints:\n  - nats: { stream: S, consumer: c, subject: a }\n    path: /a\n    secret_env: X\n    patterns: { a: x }\n    body: none\n    message: { machine: notify }\n",
			want: []want{{ep, config.RuleNATS, "path is not allowed"}, {ep, config.RuleNATS, "secret_env is not allowed"}, {ep, config.RuleNATS, "patterns is not allowed"}, {ep, config.RuleNATS, "body is not allowed"}}},
		{name: "read with a stream", body: "nats: { url: nats://h:4222 }\nendpoints:\n  - nats: { stream: S, consumer: c, subject: a }\n    action: read\n    read: { machine: notify }\n",
			want: []want{{ep, config.RuleNATS, "nats.stream and nats.consumer are not allowed with action: read"}}},
		{name: "reply with a reply block", body: "nats: { url: nats://h:4222 }\nendpoints:\n  - nats: { stream: S, consumer: c, subject: a }\n    action: reply\n    reply: { to: x, event: approve }\n",
			want: []want{{ep, config.RuleNATS, "reply is not allowed with nats"}}},
		{name: "placeholder", body: emit("{ stream: S, consumer: c, subject: a }", "{ title: '{{t}}' }"),
			want: []want{{ep, config.RulePlaceholders, "has no path parameters"}}},
		{name: "missing names and subject", body: emit("{ dead_letter: 'x.*' }", "{}"),
			want: []want{{"nats:/", config.RuleNATS, "nats.stream is required"}, {"nats:/", config.RuleNATS, "nats.consumer is required"}, {"nats:/", config.RuleNATS, "nats.subject is required"}, {"nats:/", config.RuleNATS, "nats.dead_letter holds a wildcard"}}},
		{name: "bad names", body: emit("{ stream: a.b, consumer: 'c d', subject: 'a.b*' }", "{}"),
			want: []want{{"nats:a.b/c d", config.RuleNATS, "nats.stream"}, {"nats:a.b/c d", config.RuleNATS, "nats.consumer"}, {"nats:a.b/c d", config.RuleNATS, "not a whole token"}}},
		{name: "duplicate consumer", body: "nats: { url: nats://h:4222 }\nendpoints:\n  - nats: { stream: S, consumer: c, subject: a }\n    message: { machine: notify }\n  - nats: { stream: S, consumer: c, subject: b }\n    message: { machine: notify }\n",
			want: []want{{ep, config.RuleNATS, "duplicate consumer"}}},
		{name: "index past the subject", body: emit("{ stream: S, consumer: c, subject: a.* }", "{ title: { from: subject_token, index: 2, pattern: x } }"),
			want: []want{{ep, config.RuleNATS, "index 2 is past the subject's 2 tokens"}}},
		{name: "source shape", body: emit("{ stream: S, consumer: c, subject: a.* }", "{ title: { from: header, index: 1, pattern: '(' }, priority: { from: subject_token, colour: red }, count: { from: subject_token, pattern: x } }"),
			want: []want{{ep, config.RuleNATS, `from "header" is not subject_token`}, {ep, config.RulePatterns, "pattern does not compile"}, {ep, config.RuleNATS, "field colour not found"}, {ep, config.RuleNATS, "index is required"}}},
		{name: "unknown data", body: emit("{ stream: S, consumer: c, subject: a.* }", "{ nope: { from: subject_token, index: 1, pattern: x }, count: two }"),
			want: []want{{ep, config.RuleParams, `machine notify has no data "nope"`}, {ep, config.RuleParams, "count is int, the value is string"}}},
		{name: "creds and nkey", body: "nats: { url: nats://h:4222, creds_env: C, nkey_env: K }\nendpoints:\n  - nats: { stream: S, consumer: c, subject: a }\n    message: { machine: notify }\n",
			env:  map[string]string{"C": "-", "K": " "},
			want: []want{{"", config.RuleNATS, "cannot both be set"}, {"", config.RuleSecrets, "nats.creds_env: C is not set"}, {"", config.RuleSecrets, "nats.nkey_env: K is blank"}}},
		{name: "tls_ca missing", body: "nats: { url: tls://h:4222, tls_ca: nope.pem }\nendpoints:\n  - nats: { stream: S, consumer: c, subject: a }\n    message: { machine: notify }\n",
			want: []want{{"", config.RuleNATS, "nats.tls_ca"}}},
		{name: "HTTP endpoint with a token param", body: "endpoints:\n  - path: /a\n    message: { machine: notify, params: { title: { from: subject_token, index: 0, pattern: x } } }\n",
			want: []want{{"/a", config.RulePlaceholders, "must be a string, int or bool, not a mapping"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("DECREE_GO_SECRET", goodSecret)
			for k, v := range tc.env {
				t.Setenv(k, v)
				if v == "-" {
					os.Unsetenv(k)
				}
			}
			c := load(t, newProject(t), decreetest.New(t), tc.body)
			matchErrors(t, config.Validate(c, config.Options{}), tc.want)
		})
	}
}

func TestRedactURL(t *testing.T) {
	if got := config.RedactURL("nats://u:secret@a:4222,nats://b:4222"); got != "nats://a:4222,nats://b:4222" {
		t.Errorf("RedactURL = %q", got)
	}
}

func TestNATSEgressValid(t *testing.T) {
	t.Setenv("DECREE_GO_SECRET", goodSecret)
	c := load(t, newProject(t), decreetest.New(t), `nats:
  url: nats://127.0.0.1:4222
  egress: { project: shop, machines: [notify] }
endpoints:
  - path: /a
    message: { machine: notify }
`)
	if errs := config.Validate(c, config.Options{}); errs != nil {
		t.Fatalf("valid egress config rejected:\n%v", errs)
	}
	e := c.NATS.Egress
	if e.Project != "shop" || !slices.Equal(e.Machines, []string{"notify"}) {
		t.Errorf("egress = %+v", e)
	}
	if e.Prefix() != "decree" || e.StreamSubject() != "decree.runs.>" {
		t.Errorf("Prefix %q, StreamSubject %q; want the default decree", e.Prefix(), e.StreamSubject())
	}
	e.SubjectPrefix = "acme.decree"
	if e.StreamSubject() != "acme.decree.runs.>" {
		t.Errorf("StreamSubject = %q", e.StreamSubject())
	}
}

func TestNATSEgressRules(t *testing.T) {
	body := func(egress string) string {
		return "nats: { url: nats://127.0.0.1:4222, egress: " + egress + " }\nendpoints:\n  - path: /a\n    message: { machine: notify }\n"
	}
	cases := []struct {
		name string
		body string
		want []want
	}{
		{name: "no project", body: body("{ machines: [notify] }"),
			want: []want{{"", config.RuleNATS, "nats.egress.project is required"}}},
		{name: "project not a KV key", body: body("{ project: 'my shop' }"),
			want: []want{{"", config.RuleNATS, `nats.egress.project "my shop"`}}},
		{name: "project ends with a dot", body: body("{ project: 'shop.' }"),
			want: []want{{"", config.RuleNATS, `nats.egress.project "shop."`}}},
		{name: "prefix with a wildcard", body: body("{ project: shop, subject_prefix: 'a.*' }"),
			want: []want{{"", config.RuleNATS, "nats.egress.subject_prefix holds a wildcard"}}},
		{name: "prefix with an empty token", body: body("{ project: shop, subject_prefix: 'a..b' }"),
			want: []want{{"", config.RuleNATS, "nats.egress.subject_prefix has an empty token"}}},
		{name: "unknown machine", body: body("{ project: shop, machines: [notify, fulfil] }"),
			want: []want{{"", config.RuleMachine, "nats.egress.machines: machine fulfil: no file"}}},
		{name: "machine named twice", body: body("{ project: shop, machines: [notify, notify] }"),
			want: []want{{"", config.RuleNATS, "nats.egress.machines: notify is named twice"}}},
		{name: "bad machine name", body: body("{ project: shop, machines: ['../x'] }"),
			want: []want{{"", config.RuleNATS, `nats.egress.machines: "../x" is not a machine name`}}},
		{name: "no url", body: "nats: { egress: { project: shop } }\nendpoints:\n  - path: /a\n    message: { machine: notify }\n",
			want: []want{{"", config.RuleNATS, "nats.url is required"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("DECREE_GO_SECRET", goodSecret)
			c := load(t, newProject(t), decreetest.New(t), tc.body)
			matchErrors(t, config.Validate(c, config.Options{}), tc.want)
		})
	}
}
