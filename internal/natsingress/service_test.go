package natsingress

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/micro"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/decreetest"
	"github.com/jtmckay/decree-go/internal/statefs"
)

const (
	runID = "20261205T060511.812166Z-611573"
	// runJSON is what the stub decree prints for runID, in its own
	// layout, so a test sees it pass through unchanged.
	runJSON = "{\n  \"events\": [],\n  \"status\": \"done\"\n}\n"
)

// requestsConfig is a status endpoint and a read endpoint over the
// fulfil machine's state/status/leases.
const requestsConfig = `endpoints:
  - nats: { subject: decree.runs.get }
    action: status
  - nats: { subject: decree.read.leases }
    action: read
    read: { machine: fulfil, path: status/leases }
`

// requestsEnv is newEnv with the stub decree on PATH, answering runID,
// and the requests of requestsConfig served. It returns the state folder.
func requestsEnv(t *testing.T, body string) (*env, *decreetest.Stub, string) {
	t.Helper()
	stub := decreetest.New(t)
	stub.OnPath(t)
	stub.SetStatus(t, runID, runJSON)
	e := newEnv(t, body, nil)
	e.apply(t)
	return e, stub, config.StateDir(e.proj, "fulfil")
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// ask sends a request and returns the reply.
func ask(t *testing.T, nc *nats.Conn, subject, data string) *nats.Msg {
	t.Helper()
	m, err := nc.Request(subject, []byte(data), 5*time.Second)
	if err != nil {
		t.Fatalf("request %s %q: %v", subject, data, err)
	}
	return m
}

// errorCode is a reply's Nats-Service-Error-Code, "" for a success.
func errorCode(m *nats.Msg) string {
	return m.Header.Get(micro.ErrorCodeHeader)
}

// TestAcceptanceNATSStatus is the second acceptance criterion of 15: a
// NATS status endpoint answers a run's status, then an error with code
// 404 for an unknown id, and 400 for a payload that is not JSON.
func TestAcceptanceNATSStatus(t *testing.T) {
	e, stub, _ := requestsEnv(t, requestsConfig)

	m := ask(t, e.nc, "decree.runs.get", `{ "id": "`+runID+`" }`)
	if code := errorCode(m); code != "" {
		t.Fatalf("status: error %s %q", code, m.Header.Get(micro.ErrorHeader))
	}
	if string(m.Data) != runJSON {
		t.Errorf("status = %q, want decree status's output unchanged %q", m.Data, runJSON)
	}
	if ct := m.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	calls := stub.Calls(t)
	if last := calls[len(calls)-1]; last != "cwd="+e.proj+" status --format json -- "+runID {
		t.Errorf("decree call = %q", last)
	}

	m = ask(t, e.nc, "decree.runs.get", `{ "id": "20991205T060511.812166Z-aaaaaa" }`)
	if code := errorCode(m); code != "404" {
		t.Errorf("unknown run: code %q, want 404", code)
	}
	m = ask(t, e.nc, "decree.runs.get", `not json`)
	if code := errorCode(m); code != "400" {
		t.Errorf("not json: code %q, want 400", code)
	}
}

func TestNATSStatusPayloads(t *testing.T) {
	e, stub, _ := requestsEnv(t, requestsConfig)
	for _, p := range []string{
		`{}`, `[]`, `null`, `"x"`, `{"id": 7}`, `{"id": null}`, `{"id": ""}`,
		`{"id": "` + runID + `", "x": 1}`, `{"id": "` + runID + `"} {}`, `{"id": "a/b"}`, `{"id": "a b"}`,
	} {
		if code := errorCode(ask(t, e.nc, "decree.runs.get", p)); code != "400" {
			t.Errorf("%s: code %q, want 400", p, code)
		}
	}
	// No decree ran for any of them.
	for _, c := range stub.Calls(t) {
		if strings.Contains(c, " status ") {
			t.Errorf("decree ran: %s", c)
		}
	}

	stub.FailStatus(t, "error: disk on fire")
	m := ask(t, e.nc, "decree.runs.get", `{"id": "`+runID+`"}`)
	if code := errorCode(m); code != "500" {
		t.Errorf("failure: code %q, want 500", code)
	}
	if strings.Contains(m.Header.Get(micro.ErrorHeader), "fire") {
		t.Errorf("the reason was answered: %q", m.Header.Get(micro.ErrorHeader))
	}
	logs := e.logs.String()
	if !strings.Contains(logs, "disk on fire") || !strings.Contains(logs, `"endpoint":"nats:decree.runs.get"`) {
		t.Errorf("the failure is not logged with its endpoint:\n%s", logs)
	}
	if strings.Contains(logs, runID) {
		t.Errorf("the run id was logged:\n%s", logs)
	}
}

// TestAcceptanceNATSRead is the third acceptance criterion of 15: a NATS
// read endpoint over status/leases, holding a.json, answers {} with the
// listing, { "path": "a.json" } with its bytes and Content-Type:
// application/json, and { "path": "../x" } with an error with code 400.
func TestAcceptanceNATSRead(t *testing.T) {
	e, _, state := requestsEnv(t, requestsConfig)
	const lease = `{"holder":"a"}`
	writeFile(t, filepath.Join(state, "status", "leases", "a.json"), lease)

	m := ask(t, e.nc, "decree.read.leases", `{}`)
	if code := errorCode(m); code != "" {
		t.Fatalf("listing: error %s", code)
	}
	var l statefs.Listing
	if err := json.Unmarshal(m.Data, &l); err != nil {
		t.Fatalf("listing %q: %v", m.Data, err)
	}
	if l.Path != "" || len(l.Items) != 1 || l.Items[0].Name != "a.json" || l.Items[0].Type != "file" || l.Items[0].Href != "a.json" || *l.Items[0].Size != int64(len(lease)) {
		t.Errorf("listing = %s", m.Data)
	}
	if ct := m.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("listing Content-Type = %q", ct)
	}

	m = ask(t, e.nc, "decree.read.leases", `{ "path": "a.json" }`)
	if code := errorCode(m); code != "" {
		t.Fatalf("file: error %s", code)
	}
	if string(m.Data) != lease {
		t.Errorf("file = %q", m.Data)
	}
	sum := sha256.Sum256([]byte(lease))
	fi, err := os.Stat(filepath.Join(state, "status", "leases", "a.json"))
	if err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]string{
		"Content-Type":  "application/json",
		"ETag":          `"` + hex.EncodeToString(sum[:]) + `"`,
		"Last-Modified": fi.ModTime().UTC().Format(http.TimeFormat),
	} {
		if got := m.Header.Get(k); got != want {
			t.Errorf("file %s = %q, want %q", k, got, want)
		}
	}

	m = ask(t, e.nc, "decree.read.leases", `{ "path": "../x" }`)
	if code := errorCode(m); code != "400" {
		t.Errorf("../x: code %q, want 400", code)
	}
}

// TestNATSReadContainment: SPEC.md §14's rules apply unchanged: below
// read.path, nothing outside state/, no dotfile, no FIFO; a directory's
// href requests it.
func TestNATSReadContainment(t *testing.T) {
	e, _, state := requestsEnv(t, requestsConfig)
	leases := filepath.Join(state, "status", "leases")
	writeFile(t, filepath.Join(leases, "old", "b.md"), "# b\n")
	writeFile(t, filepath.Join(leases, ".hidden"), "secret")
	writeFile(t, filepath.Join(e.proj, ".decree", "machines", "fulfil", ".env"), "TOKEN=secret\n")
	if err := os.Symlink("../../../.env", filepath.Join(leases, "env.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(".hidden", filepath.Join(leases, "hidden.txt")); err != nil {
		t.Fatal(err)
	}
	if err := mkfifo(filepath.Join(leases, "pipe")); err != nil {
		t.Skipf("no FIFO here: %v", err)
	}

	m := ask(t, e.nc, "decree.read.leases", `{}`)
	var l statefs.Listing
	if err := json.Unmarshal(m.Data, &l); err != nil {
		t.Fatal(err)
	}
	if len(l.Items) != 1 || l.Items[0].Name != "old" || l.Items[0].Href != "old/" {
		t.Errorf("listing = %s", m.Data)
	}
	m = ask(t, e.nc, "decree.read.leases", `{"path": "old/"}`)
	if err := json.Unmarshal(m.Data, &l); err != nil {
		t.Fatal(err)
	}
	if l.Path != "old" || len(l.Items) != 1 || l.Items[0].Href != "old/b.md" {
		t.Errorf("old/ listing = %s", m.Data)
	}
	m = ask(t, e.nc, "decree.read.leases", `{"path": "old/b.md"}`)
	if errorCode(m) != "" || string(m.Data) != "# b\n" || m.Header.Get("Content-Type") != "text/markdown; charset=utf-8" {
		t.Errorf("old/b.md: %q %v", m.Data, m.Header)
	}

	for p, want := range map[string]string{
		"missing.json": "404",
		"env.txt":      "404",
		"hidden.txt":   "404",
		"pipe":         "404",
		"old/b.md/x":   "404",
		".hidden":      "400",
		"a b":          "400",
		"old//b.md":    "400",
		"%2e%2e":       "400",
		"old/../../x":  "400",
		"/etc/passwd":  "400",
	} {
		m := ask(t, e.nc, "decree.read.leases", `{"path": "`+p+`"}`)
		if code := errorCode(m); code != want {
			t.Errorf("%s: code %q, want %s", p, code, want)
		}
	}
	for _, p := range []string{`{"path": 1}`, `{"rest": "a"}`, `[]`} {
		if code := errorCode(ask(t, e.nc, "decree.read.leases", p)); code != "400" {
			t.Errorf("%s: code %q, want 400", p, code)
		}
	}
}

// TestNATSReadTooLarge: a file larger than the server's max_payload is an
// error with code 413.
func TestNATSReadTooLarge(t *testing.T) {
	e, _, state := requestsEnv(t, requestsConfig)
	max := e.nc.MaxPayload()
	writeFile(t, filepath.Join(state, "status", "leases", "big.bin"), strings.Repeat("x", int(max)+1))
	if code := errorCode(ask(t, e.nc, "decree.read.leases", `{"path": "big.bin"}`)); code != "413" {
		t.Errorf("code %q, want 413", code)
	}
	// One that fits the payload but not with its headers is a 413 too.
	writeFile(t, filepath.Join(state, "status", "leases", "edge.bin"), strings.Repeat("x", int(max)))
	if code := errorCode(ask(t, e.nc, "decree.read.leases", `{"path": "edge.bin"}`)); code != "413" {
		t.Errorf("edge: code %q, want 413", code)
	}
}

// serviceInfo requests $SRV.INFO.decree-go.
func serviceInfo(t *testing.T, nc *nats.Conn) micro.Info {
	t.Helper()
	m := ask(t, nc, "$SRV.INFO."+ServiceName, "")
	var info micro.Info
	if err := json.Unmarshal(m.Data, &info); err != nil {
		t.Fatalf("info %q: %v", m.Data, err)
	}
	return info
}

// TestAcceptanceServiceInfo is the fourth acceptance criterion of 15:
// $SRV.INFO.decree-go lists one service endpoint for each NATS status
// and read endpoint.
func TestAcceptanceServiceInfo(t *testing.T) {
	e, _, _ := requestsEnv(t, requestsConfig)
	info := serviceInfo(t, e.nc)
	if info.Name != ServiceName || info.Version != ServiceVersion {
		t.Errorf("info = %+v", info)
	}
	got := map[string]string{}
	for _, ep := range info.Endpoints {
		got[ep.Subject] = ep.Metadata["action"]
	}
	want := map[string]string{"decree.runs.get": "status", "decree.read.leases": "read"}
	if len(info.Endpoints) != 2 || got["decree.runs.get"] != want["decree.runs.get"] || got["decree.read.leases"] != want["decree.read.leases"] {
		t.Errorf("endpoints = %+v, want one per endpoint %v", info.Endpoints, want)
	}
	// $SRV.PING finds it too.
	if m := ask(t, e.nc, "$SRV.PING."+ServiceName, ""); !strings.Contains(string(m.Data), ServiceName) {
		t.Errorf("ping = %s", m.Data)
	}
}

// TestServiceReload: the service's endpoints follow a reload: a changed
// read applies in place, an added subject restarts the service with it,
// and a config without status or read endpoints stops it.
func TestServiceReload(t *testing.T) {
	e, _, state := requestsEnv(t, requestsConfig)
	writeFile(t, filepath.Join(state, "status", "leases", "a.json"), "{}")
	writeFile(t, filepath.Join(state, "other", "b.json"), `{"b":1}`)
	before := serviceInfo(t, e.nc).ID

	e.cfg = e.load(t, strings.Replace(requestsConfig, "path: status/leases", "path: other", 1))
	e.apply(t)
	if m := ask(t, e.nc, "decree.read.leases", `{"path": "b.json"}`); string(m.Data) != `{"b":1}` {
		t.Errorf("after the read changed: %q %v", m.Data, m.Header)
	}
	if id := serviceInfo(t, e.nc).ID; id != before {
		t.Errorf("the service restarted for a changed read: %s, was %s", id, before)
	}

	e.cfg = e.load(t, requestsConfig+"  - nats: { subject: decree.runs.status }\n    action: status\n")
	e.apply(t)
	info := serviceInfo(t, e.nc)
	if len(info.Endpoints) != 3 {
		t.Errorf("after adding one: %+v", info.Endpoints)
	}
	if m := ask(t, e.nc, "decree.runs.status", `{"id": "`+runID+`"}`); string(m.Data) != runJSON {
		t.Errorf("added endpoint: %q", m.Data)
	}

	e.cfg = e.load(t, "endpoints:\n  - nats: { stream: S, consumer: c, subject: orders.x }\n    message: { machine: fulfil }\n")
	if err := e.in.Apply(e.cfg); err != nil {
		t.Fatal(err)
	}
	// Stopping drains the subscriptions: they end once what is pending
	// was answered.
	gone := func(subject string) func() bool {
		return func() bool {
			_, err := e.nc.Request(subject, []byte(`{"id": "`+runID+`"}`), 200*time.Millisecond)
			return err != nil
		}
	}
	waitFor(t, "the service to stop", gone("$SRV.INFO."+ServiceName))
	waitFor(t, "the removed endpoint to stop", gone("decree.runs.get"))
}
