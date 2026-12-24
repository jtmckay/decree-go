package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jtmckay/decree-go/internal/config"
)

const extraEndpoint = `
  - path: /extra
    body: optional
    message: { machine: flags }
`

// replaceFile replaces path as an editor does: a new file renamed over
// the old one, with a modification time that is surely different.
func replaceFile(t *testing.T, path, content string, mod time.Time) {
	t.Helper()
	tmp := filepath.Join(filepath.Dir(path), ".decree-go.yml.tmp")
	write(t, tmp, content)
	if err := os.Chtimes(tmp, mod, mod); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) live(t *testing.T) *Live {
	t.Helper()
	l := NewLive(f.path, f.cfg, f.srv)
	l.PollInterval = 20 * time.Millisecond
	l.Settle = 50 * time.Millisecond
	return l
}

// runForTest polls the config until the test ends.
func (l *Live) runForTest(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); l.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
}

func liveDo(t *testing.T, l *Live, r req) int {
	t.Helper()
	if r.method == "" {
		r.method = http.MethodPost
	}
	hr := httptest.NewRequest(r.method, "http://decree-go.test"+r.path, strings.NewReader(r.body))
	if r.bearer != "" {
		hr.Header.Set("Authorization", "Bearer "+r.bearer)
	}
	rec := httptest.NewRecorder()
	l.ServeHTTP(rec, hr)
	return rec.Code
}

// TestReloadSwapsOnValidChange: polling sees the replaced file, and after
// the settle the new route table serves.
func TestReloadSwapsOnValidChange(t *testing.T) {
	f := newFixture(t, exampleConfig(t))
	logs := captureLogs(f.srv)
	l := f.live(t)
	before, _ := l.ConfigState()
	l.runForTest(t)

	if got := liveDo(t, l, req{path: "/extra", bearer: secret}); got != http.StatusNotFound {
		t.Fatalf("/extra before the reload: %d, want 404", got)
	}
	cfg := strings.Replace(exampleConfig(t), "  - path: /notify\n", extraEndpoint+"\n  - path: /notify\n", 1)
	replaceFile(t, f.path, cfg, time.Now().Add(time.Minute))
	waitFor(t, "the reload", func() bool { return liveDo(t, l, req{path: "/extra", bearer: secret}) == http.StatusAccepted })

	loadedAt, err := l.ConfigState()
	if err != nil || !loadedAt.After(before) {
		t.Errorf("ConfigState = %v, %v; want a later load and no error", loadedAt, err)
	}
	if got := liveDo(t, l, req{path: "/notify/backup", bearer: secret, body: "x"}); got != http.StatusAccepted {
		t.Errorf("/notify/backup after the reload: %d, want 202", got)
	}
	if !strings.Contains(logs.String(), `"msg":"config reloaded"`) {
		t.Errorf("no reload record:\n%s", logs)
	}
	// The stub's calls: validation's --version and check at startup only;
	// a reload that changes neither decree nor project runs no decree
	// check, and an emit runs no decree.
	if calls := f.stub.Calls(t); len(calls) != 2 {
		t.Errorf("decree calls %q, want only startup's --version and check", calls)
	}
}

// TestAcceptanceInvalidReloadKeepsOld is the second acceptance criterion
// of 03: after the config is replaced with an invalid one, requests still
// use the old routes, and the error is recorded until a valid one loads.
func TestAcceptanceInvalidReloadKeepsOld(t *testing.T) {
	f := newFixture(t, exampleConfig(t))
	logs := captureLogs(f.srv)
	l := f.live(t)
	l.runForTest(t)

	invalid := strings.Replace(exampleConfig(t), "machine: comfy_image", "machine: missing", 1) + extraEndpoint
	replaceFile(t, f.path, invalid, time.Now().Add(time.Minute))
	waitFor(t, "the failed reload", func() bool { _, err := l.ConfigState(); return err != nil })

	_, err := l.ConfigState()
	var errs config.Errors
	if !errors.As(err, &errs) || !strings.Contains(err.Error(), "machine missing") {
		t.Fatalf("recorded error %v, want the validation errors", err)
	}
	for _, c := range []struct {
		r      req
		status int
	}{
		{req{path: "/notify/backup", bearer: secret, body: "x"}, 202},
		{req{path: "/comfy/a/b", bearer: comfySecret, body: "x"}, 202},
		{req{path: "/extra", bearer: secret}, 404},
	} {
		if got := liveDo(t, l, c.r); got != c.status {
			t.Errorf("%s: %d, want %d", c.r.path, got, c.status)
		}
	}
	if e := f.emits(t)[1]; e.Machine != "comfy_image" {
		t.Errorf("the old route emitted to %q", e.Machine)
	}
	if !strings.Contains(logs.String(), "machine missing") {
		t.Errorf("the error is not logged:\n%s", logs)
	}

	// Unparseable YAML is recorded too.
	replaceFile(t, f.path, "endpoints: [", time.Now().Add(2*time.Minute))
	waitFor(t, "the second failed reload", func() bool {
		_, err := l.ConfigState()
		return err != nil && !strings.Contains(err.Error(), "machine missing")
	})
	if got := liveDo(t, l, req{path: "/notify/backup", bearer: secret, body: "x"}); got != 202 {
		t.Errorf("after unparseable YAML: %d, want 202", got)
	}

	// A valid config clears the error.
	replaceFile(t, f.path, exampleConfig(t)+extraEndpoint, time.Now().Add(3*time.Minute))
	waitFor(t, "the valid reload", func() bool { _, err := l.ConfigState(); return err == nil })
	if got := liveDo(t, l, req{path: "/extra", bearer: secret}); got != 202 {
		t.Errorf("/extra after the valid reload: %d, want 202", got)
	}
}

// TestReloadInFlightFinishesOnOldTable: a request that started before the
// swap finishes on the route table it started on.
func TestReloadInFlightFinishesOnOldTable(t *testing.T) {
	f := newFixture(t, exampleConfig(t))
	f.sock.SetDelay("emit", time.Second)
	l := f.live(t)
	status := make(chan int, 1)
	go func() { status <- liveDo(t, l, req{path: "/comfy/a/b", bearer: comfySecret, body: "x"}) }()
	waitFor(t, "the emit to reach decree", func() bool { return len(f.emits(t)) == 1 })

	// The new config has no /comfy endpoint at all.
	cfg := exampleConfig(t)
	cfg = cfg[:strings.Index(cfg, "  - path: /comfy/")]
	write(t, f.path, cfg)
	if err := l.Reload(); err != nil {
		t.Fatal(err)
	}
	if got := liveDo(t, l, req{path: "/comfy/a/b", bearer: comfySecret, body: "x"}); got != http.StatusNotFound {
		t.Errorf("/comfy after the reload: %d, want 404", got)
	}
	if got := <-status; got != http.StatusAccepted {
		t.Errorf("in-flight /comfy: %d, want 202", got)
	}
}

// TestReloadLimitsAndBudgets: new limits apply, and what was spent stays
// spent across the reload.
func TestReloadLimitsAndBudgets(t *testing.T) {
	f := newFixture(t, limitsConfig(t, 60, 3))
	f.clock()
	l := f.live(t)
	for i := 0; i < 3; i++ {
		liveDo(t, l, req{path: "/nope"})
	}
	write(t, f.path, limitsConfig(t, 60, 4))
	if err := l.Reload(); err != nil {
		t.Fatal(err)
	}
	if got := liveDo(t, l, req{path: "/nope"}); got != http.StatusNotFound {
		t.Errorf("fourth failure with rate_fail_max 4: %d, want 404", got)
	}
	if got := liveDo(t, l, req{path: "/nope"}); got != http.StatusTooManyRequests {
		t.Errorf("fifth failure: %d, want 429", got)
	}
}

// TestReloadRestartOnlyKeys: listen, project and daemon.* log a warning;
// the reload still applies the rest, and the project being served stays.
func TestReloadRestartOnlyKeys(t *testing.T) {
	f := newFixture(t, exampleConfig(t))
	logs := captureLogs(f.srv)
	l := f.live(t)

	// A second project, valid on its own, with the same machines.
	other := t.TempDir()
	for _, m := range []string{"notify", "comfy_image", "flags", "gpu_lease"} {
		raw, err := os.ReadFile(config.MachineFile(f.proj, m))
		if err != nil {
			t.Fatal(err)
		}
		write(t, config.MachineFile(other, m), string(raw))
	}
	cfg := exampleConfig(t)
	cfg = strings.Replace(cfg, "listen: 127.0.0.1:8801", "listen: 127.0.0.1:9901", 1)
	cfg = "project: " + other + "\n" + cfg
	cfg = strings.Replace(cfg, "enabled: true", "enabled: false", 1)
	cfg = strings.Replace(cfg, "interval: 2s", "interval: 5s", 1)
	write(t, f.path, cfg+extraEndpoint)
	if err := l.Reload(); err != nil {
		t.Fatal(err)
	}
	var warned []string
	for _, m := range logs.records(t) {
		if m["level"] == "WARN" {
			warned = append(warned, fmt.Sprint(m["key"]))
		}
	}
	if got := strings.Join(warned, " "); got != "listen project daemon.enabled daemon.interval" {
		t.Errorf("warnings for %q", got)
	}
	if got := liveDo(t, l, req{path: "/extra", bearer: secret}); got != http.StatusAccepted {
		t.Fatalf("/extra: %d, want 202", got)
	}
	// The emit went to the running project's socket.
	if e := f.emits(t); len(e) != 1 || e[0].Machine != "flags" {
		t.Errorf("the running project's socket got %v", e)
	}
	// The project changed, so step 7 ran: decree check in the new project.
	if calls := f.stub.Calls(t); !strings.Contains(strings.Join(calls, "\n"), "cwd="+other+" check") {
		t.Errorf("no decree check in the new project: %q", calls)
	}
}

// TestReloadRunsDecreeCheckWhenDecreeChanges: step 7 runs, and fails the
// reload, only when decree or project changed.
func TestReloadRunsDecreeCheckWhenDecreeChanges(t *testing.T) {
	f := newFixture(t, exampleConfig(t))
	l := f.live(t)
	f.stub.SetCheck(t, `{"errors":[{"file":"machines/bad/machine.yml","line":1,"message":"bad","rule":null}],"valid":false,"warnings":[]}`, 1)

	write(t, f.path, exampleConfig(t)+extraEndpoint)
	if err := l.Reload(); err != nil {
		t.Fatalf("same decree: %v", err)
	}
	write(t, f.path, strings.Replace(exampleConfig(t), "decree: decree", "decree: "+f.stub.Path, 1))
	if err := l.Reload(); err == nil {
		t.Fatal("a changed decree whose check fails: reload succeeded")
	}
	if got := liveDo(t, l, req{path: "/extra", bearer: secret}); got != http.StatusAccepted {
		t.Errorf("/extra: %d, want 202 from the kept config", got)
	}
}

// TestReloadRace: concurrent requests while the config is reloaded over
// and over. Run with -race.
func TestReloadRace(t *testing.T) {
	base := limitsConfig(t, 100000, 100000)
	f := newFixture(t, base)
	captureLogs(f.srv)
	l := f.live(t)
	l.PollInterval = 5 * time.Millisecond
	l.Settle = 5 * time.Millisecond
	l.runForTest(t)
	ts := httptest.NewServer(l)
	defer ts.Close()

	configs := []string{
		base,
		base + extraEndpoint,
		strings.Replace(base, "machine: notify", "machine: missing", 1),
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			paths := []string{"/notify/a$b", "/nope", "/extra", "/comfy/a/b"}
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				r, _ := http.NewRequest("POST", ts.URL+paths[(g+i)%len(paths)], strings.NewReader("x"))
				r.Header.Set("Authorization", "Bearer "+secret)
				resp, err := http.DefaultClient.Do(r)
				if err != nil {
					t.Error(err)
					return
				}
				resp.Body.Close()
			}
		}(g)
	}
	for i := 0; i < 30; i++ {
		replaceFile(t, f.path, configs[i%len(configs)], time.Now().Add(time.Duration(i+1)*time.Minute))
		if i%2 == 0 {
			_ = l.Reload()
		}
		l.ConfigState()
		time.Sleep(5 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
}

// TestReloadReplySecret: a reply endpoint's changed secret_env takes
// effect on reload, and a reload whose secret is missing keeps the old
// table.
func TestReloadReplySecret(t *testing.T) {
	f := newFixture(t, exampleConfig(t))
	captureLogs(f.srv)
	l := f.live(t)
	newApproveSecret := strings.Repeat("n", 33)
	t.Setenv("NEW_APPROVE_SECRET", newApproveSecret)

	cfg := strings.Replace(exampleConfig(t), "secret_env: DECREE_GO_APPROVE_SECRET", "secret_env: NEW_APPROVE_SECRET", 1)
	if cfg == exampleConfig(t) {
		t.Fatal("the example config has no reply secret to change")
	}
	write(t, f.path, cfg)
	if err := l.Reload(); err != nil {
		t.Fatalf("reload: %v", err)
	}
	for _, c := range []struct {
		r      req
		status int
	}{
		{req{path: "/approve/r", bearer: approveSecret}, 401},
		{req{path: "/approve/r", bearer: newApproveSecret}, 202},
		{req{path: "/notify/backup", bearer: secret, body: "x"}, 202},
	} {
		if got := liveDo(t, l, c.r); got != c.status {
			t.Errorf("%s %s with %.1s…: %d, want %d", c.r.method, c.r.path, c.r.bearer, got, c.status)
		}
	}

	// A secret that is not set fails the reload; the table that serves
	// keeps the secrets it had.
	write(t, f.path, strings.Replace(cfg, "secret_env: NEW_APPROVE_SECRET", "secret_env: UNSET_APPROVE_SECRET", 1))
	err := l.Reload()
	if err == nil || !strings.Contains(err.Error(), "UNSET_APPROVE_SECRET is not set") {
		t.Fatalf("reload with an unset secret: %v", err)
	}
	if got := liveDo(t, l, req{path: "/approve/r2", bearer: newApproveSecret}); got != 202 {
		t.Errorf("reply after the failed reload: %d, want 202", got)
	}
}

// TestReloadKeepsOpenAPISwitch: the environment's settings are read at
// startup, so a reload keeps /openapi.json off, or on.
func TestReloadKeepsOpenAPISwitch(t *testing.T) {
	for _, on := range []bool{false, true} {
		f := newFixtureWith(t, exampleConfig(t), Options{OpenAPI: on})
		captureLogs(f.srv)
		l := f.live(t)
		replaceFile(t, f.path, strings.Replace(exampleConfig(t), "  - path: /notify\n", extraEndpoint+"\n  - path: /notify\n", 1), time.Now().Add(time.Minute))
		if err := l.Reload(); err != nil {
			t.Fatal(err)
		}
		want := 404
		if on {
			want = 200
		}
		if got := liveDo(t, l, req{method: "GET", path: "/openapi.json"}); got != want {
			t.Errorf("openapi %v after a reload: %d, want %d", on, got, want)
		}
	}
}

// TestReloadEgressRestartOnly: against the startup config, a change to
// nats.egress alone warns for nats.egress, not for the nats: connection;
// a change to the connection alone warns for nats.
func TestReloadEgressRestartOnly(t *testing.T) {
	const boot = "nats: { url: nats://127.0.0.1:4222, egress: { project: shop } }\n"
	f := newFixture(t, boot+exampleConfig(t))
	logs := captureLogs(f.srv)
	l := f.live(t)
	seen := 0
	for _, step := range []struct{ nats, want string }{
		{"nats: { url: nats://127.0.0.1:4222, egress: { project: shop, machines: [notify] } }\n", "nats.egress"},
		{"nats: { url: nats://127.0.0.1:4223, egress: { project: shop } }\n", "nats"},
		{"nats: { url: nats://127.0.0.1:4222 }\n", "nats.egress"},
		{boot, ""},
	} {
		write(t, f.path, step.nats+exampleConfig(t))
		if err := l.Reload(); err != nil {
			t.Fatal(err)
		}
		recs := logs.records(t)
		var warned []string
		for _, m := range recs[seen:] {
			if m["level"] == "WARN" {
				warned = append(warned, fmt.Sprint(m["key"]))
			}
		}
		seen = len(recs)
		if got := strings.Join(warned, " "); got != step.want {
			t.Errorf("%q: warnings for %q, want %q", step.nats, got, step.want)
		}
	}
}

// runningLive is a Live polling a fixture of the example config, whose
// failed reloads are retried only every retry.
func runningLive(t *testing.T, retry time.Duration) (*fixture, *Live, *logBuffer) {
	t.Helper()
	f := newFixture(t, exampleConfig(t))
	logs := captureLogs(f.srv)
	l := f.live(t)
	l.RetryInterval = retry
	return f, l, logs
}

const boostMachine = `name: boost
description: test machine
initial: go
data:
  LEVEL
states:
  go: { invoke: go, transitions: { done: done } }
  done: { final: true }
`

const boostEndpoint = `
  - path: /boost/{level}
    body: optional
    message: { machine: boost, params: { level: "{{level}}" } }
`

// TestReloadAfterMachineChanges: a config refused because a machine is
// missing, or lacks a param, is loaded once the machine.yml has it, with
// the config file untouched; and a later change of the param's type
// applies too. RetryInterval is an hour: only the watch can do it.
func TestReloadAfterMachineChanges(t *testing.T) {
	f, l, _ := runningLive(t, time.Hour)
	l.runForTest(t)
	failsWith := func(want string) {
		t.Helper()
		waitFor(t, "the error "+want, func() bool {
			_, err := l.ConfigState()
			return err != nil && strings.Contains(err.Error(), want)
		})
	}
	machine := config.MachineFile(f.proj, "boost")

	replaceFile(t, f.path, exampleConfig(t)+boostEndpoint, time.Now().Add(time.Minute))
	failsWith("machine boost: no file")
	write(t, machine, strings.Replace(boostMachine, "LEVEL", "other: { type: int, default: 1 }", 1))
	failsWith(`machine boost has no data "level"`)
	if h := l.health(); h.OK || h.Config.Error == nil {
		t.Errorf("healthy with a refused config: %+v", h)
	}

	write(t, machine, strings.Replace(boostMachine, "LEVEL", "level: { type: string, default: low }", 1))
	waitFor(t, "the reload", func() bool { _, err := l.ConfigState(); return err == nil })
	if got := liveDo(t, l, req{path: "/boost/high", bearer: secret}); got != http.StatusAccepted {
		t.Fatalf("/boost/high: %d, want 202", got)
	}

	// The types serve as the machine.yml now gives them.
	write(t, machine, strings.Replace(boostMachine, "LEVEL", "level: { type: int, default: 1 }", 1))
	waitFor(t, "level to be an int", func() bool {
		return liveDo(t, l, req{path: "/boost/high", bearer: secret}) == http.StatusBadRequest
	})
}

// TestReloadRetriesFailure: a config refused for what no watched file
// holds is tried again every RetryInterval; the same error is logged once.
func TestReloadRetriesFailure(t *testing.T) {
	f, l, logs := runningLive(t, 20*time.Millisecond)
	l.runForTest(t)
	cfg := strings.Replace(exampleConfig(t), "secret_env: COMFY_SECRET", "secret_env: LATE_SECRET", 1)
	replaceFile(t, f.path, cfg, time.Now().Add(time.Minute))
	waitFor(t, "the failed reload", func() bool { _, err := l.ConfigState(); return err != nil })
	time.Sleep(200 * time.Millisecond) // several retries
	if n := strings.Count(logs.String(), "LATE_SECRET is not set"); n != 1 {
		t.Errorf("the error is logged %d times, want once", n)
	}
	t.Setenv("LATE_SECRET", comfySecret)
	waitFor(t, "the retry", func() bool { _, err := l.ConfigState(); return err == nil })
}
