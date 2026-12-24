package main

import (
	"bytes"
	"encoding/json"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"gopkg.in/yaml.v3"

	"github.com/jtmckay/decree-go/internal/config"
)

const schemaFile = "../../decree-go.schema.json"

// compileSchema compiles decree-go.schema.json. Its draft 2020-12
// metaschema is built into the validator, so nothing is fetched.
func compileSchema(t *testing.T) *jsonschema.Schema {
	t.Helper()
	f, err := os.Open(schemaFile)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	doc, err := jsonschema.UnmarshalJSON(f)
	if err != nil {
		t.Fatalf("%s: %v", schemaFile, err)
	}
	c := jsonschema.NewCompiler()
	c.AssertFormat()
	if err := c.AddResource("decree-go.schema.json", doc); err != nil {
		t.Fatal(err)
	}
	s, err := c.Compile("decree-go.schema.json")
	if err != nil {
		t.Fatalf("%s: %v", schemaFile, err)
	}
	return s
}

// yamlInstance reads a YAML config as the JSON value the schema checks.
func yamlInstance(t *testing.T, src string) any {
	t.Helper()
	var v any
	if err := yaml.Unmarshal([]byte(src), &v); err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	inst, err := jsonschema.UnmarshalJSON(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	return inst
}

// TestAcceptanceExampleMatchesSchema is the second acceptance criterion:
// example/.decree/decree-go.yml passes decree-go.schema.json.
func TestAcceptanceExampleMatchesSchema(t *testing.T) {
	example, err := os.ReadFile("../../example/.decree/decree-go.yml")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(example), schemaLine) {
		t.Errorf("example/.decree/decree-go.yml does not start with %q", schemaLine)
	}
	if err := compileSchema(t).Validate(yamlInstance(t, string(example))); err != nil {
		t.Errorf("example/.decree/decree-go.yml does not match the schema:\n%v", err)
	}
}

// natsBlock is a valid top-level nats: block.
const natsBlock = "nats: { url: 'nats://n:4222' }\n"

// TestSchemaRejects: the schema catches the shape errors that config.Load
// or config.Validate reject.
func TestSchemaRejects(t *testing.T) {
	s := compileSchema(t)
	ok := "endpoints: [{ path: /a, message: { machine: m } }]\n"
	for _, src := range []string{
		ok,
		"endpoints: [{ path: /a, action: emit, message: { machine: m } }]\n",
		"endpoints: [{ path: '/a/{w}', action: reply, reply: { to: '{{w}}', event: review.ok } }]\n",
		"endpoints: [{ path: '/a/{w}/{e}', action: reply, body: none, reply: { to: '{{w}}', event: '{{e}}' } }]\n",
		"endpoints: [{ path: /r, action: read, read: { machine: m } }]\n",
		"endpoints: [{ path: /r, action: read, secret_env: R, read: { machine: m, path: status/leases } }]\n",
		"endpoints: [{ path: '/r/{id}', action: read, patterns: { id: '[a-z]+' }, read: { machine: m, path: 'status/leases/{{id}}.json' } }]\n",
		natsBlock + "endpoints: [{ nats: { stream: S, consumer: c, subject: 'o.*.c', dead_letter: o.dead }, action: emit, message: { machine: m, params: { r: { from: subject_token, index: 1, pattern: '[a-z]+' }, n: 2 } } }]\n",
		natsBlock + "endpoints: [{ nats: { stream: S, consumer: c, subject: decree.reply.deploy }, action: reply }]\n",
		"nats: { url: 'nats://n:4222', creds_env: NATS_CREDS, tls_ca: ca.pem, name: api }\nendpoints: [{ nats: { stream: S, consumer: c, subject: o }, message: { machine: m } }]\n",
		"nats: { url: 'nats://n:4222', egress: { project: shop } }\n" + ok,
		"nats: { url: 'nats://n:4222', egress: { project: acme/shop.eu, subject_prefix: acme.decree, machines: [fulfil, notify] } }\n" + ok,
		"endpoints: [{ path: '/runs/{id}', action: status, secret_env: R, patterns: { id: '[0-9a-f.TZ-]+' }, status: { run: '{{id}}' } }]\n",
		natsBlock + "endpoints: [{ nats: { subject: decree.runs.get }, action: status }]\n",
		natsBlock + "endpoints: [{ nats: { subject: decree.read.leases }, action: read, read: { machine: m, path: status/leases } }]\n",
		"endpoints: [{ path: /a, max_body_bytes: 1048576, mcp: false, message: { machine: m } }]\n",
		"endpoints: [{ path: /r, action: read, secret_env: R, mcp: true, read: { machine: m } }]\n",
	} {
		if err := s.Validate(yamlInstance(t, src)); err != nil {
			t.Fatalf("valid config rejected: %v\n%s", err, src)
		}
	}
	for name, src := range map[string]string{
		"no endpoints":             "listen: 127.0.0.1:1\n",
		"empty endpoints":          "endpoints: []\n",
		"unknown key":              "colour: red\n" + ok,
		"unknown daemon":           "daemon: { restart: true }\n" + ok,
		"bad duration":             "daemon: { interval: 1.5s }\n" + ok,
		"zero duration":            "limits: { rate_window: 0s }\n" + ok,
		"zero rate":                "limits: { rate_max: 0 }\n" + ok,
		"string limit":             "limits: { max_body_bytes: lots }\n" + ok,
		"no machine":               "endpoints: [{ path: /a, message: {} }]\n",
		"no path":                  "endpoints: [{ message: { machine: m } }]\n",
		"bad path":                 "endpoints: [{ path: 'a b', message: { machine: m } }]\n",
		"bad body":                 "endpoints: [{ path: /a, body: maybe, message: { machine: m } }]\n",
		"machine template":         "endpoints: [{ path: '/{m}', message: { machine: '{{m}}' } }]\n",
		"list param":               "endpoints: [{ path: /a, message: { machine: m, params: { x: [1] } } }]\n",
		"unknown endpoint":         "endpoints: [{ path: /a, method: GET, message: { machine: m } }]\n",
		"bad secret_env":           "secret_env: 'NOT A NAME'\n" + ok,
		"bad action":               "endpoints: [{ path: /a, action: answer, message: { machine: m } }]\n",
		"action: event":            "endpoints: [{ path: '/a/{w}', action: event, reply: { to: '{{w}}', event: approve } }]\n",
		"emit with reply":          "endpoints: [{ path: /a, message: { machine: m }, reply: { to: r, event: e } }]\n",
		"emit no message":          "endpoints: [{ path: /a }]\n",
		"reply no reply":           "endpoints: [{ path: /a, action: reply }]\n",
		"reply message":            "endpoints: [{ path: /a, action: reply, message: { machine: m }, reply: { to: r, event: e } }]\n",
		"reply no to":              "endpoints: [{ path: /a, action: reply, reply: { event: e } }]\n",
		"bad event name":           "endpoints: [{ path: /a, action: reply, reply: { to: r, event: Approve } }]\n",
		"unknown reply":            "endpoints: [{ path: /a, action: reply, reply: { to: r, event: e, note: x } }]\n",
		"read no read":             "endpoints: [{ path: /a, action: read }]\n",
		"read no machine":          "endpoints: [{ path: /a, action: read, read: { path: x } }]\n",
		"read message":             "endpoints: [{ path: /a, action: read, message: { machine: m }, read: { machine: m } }]\n",
		"read reply":               "endpoints: [{ path: /a, action: read, reply: { to: r, event: e }, read: { machine: m } }]\n",
		"read body":                "endpoints: [{ path: /a, action: read, body: none, read: { machine: m } }]\n",
		"emit with read":           "endpoints: [{ path: /a, message: { machine: m }, read: { machine: m } }]\n",
		"read dot dot":             "endpoints: [{ path: /a, action: read, read: { machine: m, path: status/../x } }]\n",
		"read hidden":              "endpoints: [{ path: /a, action: read, read: { machine: m, path: .env } }]\n",
		"read absolute":            "endpoints: [{ path: /a, action: read, read: { machine: m, path: /etc } }]\n",
		"read machine dir":         "endpoints: [{ path: /a, action: read, read: { machine: ../m } }]\n",
		"unknown read":             "endpoints: [{ path: /a, action: read, read: { machine: m, mode: x } }]\n",
		"old key":                  config.RemovedKey + ": {}\n" + ok,
		"nats no url":              "nats: { name: x }\n" + ok,
		"nats creds and nkey":      "nats: { url: 'nats://n:1', creds_env: A, nkey_env: B }\n" + ok,
		"nats unknown key":         "nats: { url: 'nats://n:1', token: x }\n" + ok,
		"nats with path":           natsBlock + "endpoints: [{ path: /a, nats: { stream: S, consumer: c, subject: o }, message: { machine: m } }]\n",
		"nats with secret_env":     natsBlock + "endpoints: [{ secret_env: X, nats: { stream: S, consumer: c, subject: o }, message: { machine: m } }]\n",
		"nats with body":           natsBlock + "endpoints: [{ body: none, nats: { stream: S, consumer: c, subject: o }, message: { machine: m } }]\n",
		"nats read":                natsBlock + "endpoints: [{ action: read, nats: { stream: S, consumer: c, subject: o }, read: { machine: m } }]\n",
		"nats reply block":         natsBlock + "endpoints: [{ action: reply, nats: { stream: S, consumer: c, subject: o }, reply: { to: r, event: e } }]\n",
		"nats reply wildcard":      natsBlock + "endpoints: [{ action: reply, nats: { stream: S, consumer: c, subject: 'decree.reply.*' } }]\n",
		"nats no subject":          natsBlock + "endpoints: [{ nats: { stream: S, consumer: c }, message: { machine: m } }]\n",
		"nats token no pattern":    natsBlock + "endpoints: [{ nats: { stream: S, consumer: c, subject: 'o.*' }, message: { machine: m, params: { r: { from: subject_token, index: 1 } } } }]\n",
		"nats token bad from":      natsBlock + "endpoints: [{ nats: { stream: S, consumer: c, subject: 'o.*' }, message: { machine: m, params: { r: { from: header, index: 1, pattern: x } } } }]\n",
		"nats bad stream":          natsBlock + "endpoints: [{ nats: { stream: a.b, consumer: c, subject: o }, message: { machine: m } }]\n",
		"egress no project":        "nats: { url: 'nats://n:1', egress: { machines: [m] } }\n" + ok,
		"egress bad project":       "nats: { url: 'nats://n:1', egress: { project: 'my shop' } }\n" + ok,
		"egress unknown key":       "nats: { url: 'nats://n:1', egress: { project: shop, stream: RUNS } }\n" + ok,
		"egress wildcard prefix":   "nats: { url: 'nats://n:1', egress: { project: shop, subject_prefix: 'a.*' } }\n" + ok,
		"egress machine twice":     "nats: { url: 'nats://n:1', egress: { project: shop, machines: [m, m] } }\n" + ok,
		"status no status":         "endpoints: [{ path: '/runs/{id}', action: status }]\n",
		"status body":              "endpoints: [{ path: '/runs/{id}', action: status, body: none, status: { run: '{{id}}' } }]\n",
		"status message":           "endpoints: [{ path: '/runs/{id}', action: status, message: { machine: m }, status: { run: '{{id}}' } }]\n",
		"emit with status":         "endpoints: [{ path: /a, message: { machine: m }, status: { run: x } }]\n",
		"status empty run":         "endpoints: [{ path: /a, action: status, status: { run: '' } }]\n",
		"nats status stream":       natsBlock + "endpoints: [{ action: status, nats: { stream: S, consumer: c, subject: o } }]\n",
		"nats status wildcard":     natsBlock + "endpoints: [{ action: status, nats: { subject: 'decree.runs.*' } }]\n",
		"nats status with status":  natsBlock + "endpoints: [{ action: status, nats: { subject: o }, status: { run: x } }]\n",
		"nats read dead letter":    natsBlock + "endpoints: [{ action: read, nats: { subject: o, dead_letter: d }, read: { machine: m } }]\n",
		"nats emit no stream":      natsBlock + "endpoints: [{ nats: { subject: o }, message: { machine: m } }]\n",
		"nats reply no consumer":   natsBlock + "endpoints: [{ action: reply, nats: { stream: S, subject: o } }]\n",
		"zero endpoint limit":      "endpoints: [{ path: /a, max_body_bytes: 0, message: { machine: m } }]\n",
		"huge endpoint limit":      "endpoints: [{ path: /a, max_body_bytes: 16777217, message: { machine: m } }]\n",
		"read limit":               "endpoints: [{ path: /a, action: read, max_body_bytes: 9, read: { machine: m } }]\n",
		"nats limit":               natsBlock + "endpoints: [{ max_body_bytes: 9, nats: { stream: S, consumer: c, subject: o }, message: { machine: m } }]\n",
		"mcp not a boolean":        "endpoints: [{ path: /a, mcp: opt-in, message: { machine: m } }]\n",
		"reply mcp":                "endpoints: [{ path: /a, action: reply, mcp: true, reply: { to: r, event: e } }]\n",
		"status mcp":               "endpoints: [{ path: /a, action: status, mcp: false, status: { run: x } }]\n",
		"nats mcp":                 natsBlock + "endpoints: [{ mcp: true, nats: { stream: S, consumer: c, subject: o }, message: { machine: m } }]\n",
		"nats wildcard deadletter": natsBlock + "endpoints: [{ nats: { stream: S, consumer: c, subject: o, dead_letter: 'd.*' }, message: { machine: m } }]\n",
	} {
		if err := s.Validate(yamlInstance(t, src)); err == nil {
			t.Errorf("%s: accepted:\n%s", name, src)
		}
	}
}

// TestSchemaDescribesEveryKey: every key the schema declares has a
// description, and the keys are exactly those config.Config decodes, so
// the schema cannot drift from the code.
func TestSchemaDescribesEveryKey(t *testing.T) {
	raw, err := os.ReadFile(schemaFile)
	if err != nil {
		t.Fatal(err)
	}
	var root map[string]any
	if err := json.Unmarshal(raw, &root); err != nil {
		t.Fatal(err)
	}
	defs, _ := root["$defs"].(map[string]any)
	resolve := func(n map[string]any) map[string]any {
		if ref, ok := n["$ref"].(string); ok {
			d, _ := defs[strings.TrimPrefix(ref, "#/$defs/")].(map[string]any)
			return d
		}
		return n
	}
	var walk func(where string, n map[string]any, typ reflect.Type)
	walk = func(where string, n map[string]any, typ reflect.Type) {
		n = resolve(n)
		props, _ := n["properties"].(map[string]any)
		var got []string
		for k, p := range props {
			got = append(got, k)
			pm := p.(map[string]any)
			if d, _ := pm["description"].(string); strings.TrimSpace(d) == "" {
				t.Errorf("%s%s: no description", where, k)
			}
		}
		var want []string
		fields := map[string]reflect.Type{}
		for i := 0; i < typ.NumField(); i++ {
			tag := typ.Field(i).Tag.Get("yaml")
			if tag == "" || tag == "-" {
				continue
			}
			want = append(want, tag)
			fields[tag] = typ.Field(i).Type
		}
		sort.Strings(got)
		sort.Strings(want)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: schema keys %v, config keys %v", where, got, want)
		}
		for k, p := range props {
			ft := fields[k]
			if ft == nil {
				continue
			}
			if ft.Kind() == reflect.Pointer {
				ft = ft.Elem()
			}
			pm := resolve(p.(map[string]any))
			if ft.Kind() == reflect.Slice && ft.Elem().Kind() == reflect.Struct {
				items, _ := pm["items"].(map[string]any)
				walk(where+k+"[].", items, ft.Elem())
			} else if ft.Kind() == reflect.Struct && pm["properties"] != nil {
				walk(where+k+".", pm, ft)
			}
		}
	}
	walk("", root, reflect.TypeOf(config.Config{}))
}
