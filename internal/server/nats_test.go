package server

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/decreesock"
	"github.com/jtmckay/decree-go/internal/decreetest"
)

// TestAcceptanceWatchRetriedHealth: decree's socket answers the first
// credits.watch -32603, then normally. decree-go sends it again without
// reconnecting; /healthz is unhealthy past the grace period until it
// succeeds, and then an emit is accepted.
func TestAcceptanceWatchRetriedHealth(t *testing.T) {
	cfg := strings.Replace(exampleConfig(t), "enabled: true ", "enabled: false ", 1)
	var sock *decreetest.Socket
	f := newFixtureHook(t, cfg, Options{}, func(s *decreetest.Socket) {
		sock = s
		s.SetDelay("credits.watch", 500*time.Millisecond)
		s.FailNext("credits.watch", &decreetest.RPCError{Code: decreesock.CodeInternal, Message: "Internal error"}, 1)
	})
	l := f.live(t)
	l.started = time.Now().Add(-time.Minute) // past the grace period

	waitFor(t, "the failed watch", func() bool {
		r := sock.Requests("credits.watch")
		return len(r) >= 1 && r[0].Answer != nil
	})
	connected, connectedAt := f.client.State()
	if !connected {
		t.Fatal("not connected")
	}
	code, _, body := getHealth(t, l, http.MethodGet, "/healthz")
	if code != http.StatusServiceUnavailable || field(t, body, "socket.connected") != true || field(t, body, "socket.ready") != false {
		t.Errorf("before the watch succeeded: %d %v, want 503, connected, not ready", code, body)
	}
	if rec := f.do(t, req{path: "/notify/backup", bearer: secret, body: "x"}); rec.Code != http.StatusServiceUnavailable {
		t.Errorf("an emit before the watch succeeded: %d, want 503", rec.Code)
	}

	waitFor(t, "the watch to succeed", f.client.Ready)
	if n := len(sock.Requests("credits.watch")); n != 2 {
		t.Errorf("credits.watch sent %d times, want 2", n)
	}
	if _, since := f.client.State(); !since.Equal(connectedAt) {
		t.Error("decree-go reconnected to send the watch again")
	}
	code, _, body = getHealth(t, l, http.MethodGet, "/healthz")
	if code != http.StatusOK || field(t, body, "socket.ready") != true {
		t.Errorf("after the watch succeeded: %d %v, want 200, ready", code, body)
	}
	if rec := f.do(t, req{path: "/notify/backup", bearer: secret, body: "x"}); rec.Code != http.StatusAccepted {
		t.Errorf("an emit after the watch succeeded: %d %s, want 202", rec.Code, rec.Body)
	}
}

const natsOnlyConfig = `listen: 127.0.0.1:8801
daemon: { enabled: false }
nats:
  url: nats://127.0.0.1:1
endpoints:
  - nats: { stream: S, consumer: c, subject: notify.* }
    message: { machine: notify }
  - nats: { stream: R, consumer: r, subject: decree.reply.notify }
    action: reply
`

// TestNATSOnlyServesHealth: a config with NATS endpoints and no HTTP
// endpoint serves only /healthz and /openapi.json; the document lists no
// NATS endpoint; the emit machine is watched.
func TestNATSOnlyServesHealth(t *testing.T) {
	f := newFixture(t, natsOnlyConfig)
	l := f.live(t)
	if code, _, _ := getHealth(t, l, http.MethodGet, "/healthz"); code != http.StatusOK {
		t.Errorf("/healthz: %d", code)
	}
	for _, p := range []string{"/", "/notify", "/S", "/c"} {
		if rec := f.do(t, req{path: p, bearer: secret, body: "x"}); rec.Code != http.StatusNotFound {
			t.Errorf("POST %s: %d, want 404", p, rec.Code)
		}
	}
	rec := f.do(t, req{method: http.MethodGet, path: "/openapi.json"})
	var doc struct{ Paths map[string]any }
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Paths) != 2 || doc.Paths["/healthz"] == nil || doc.Paths["/openapi.json"] == nil {
		t.Errorf("OpenAPI paths %v, want /healthz and /openapi.json only", doc.Paths)
	}
	if _, _, ok := f.client.Available("notify"); !ok {
		t.Error("the NATS endpoint's machine is not watched")
	}
}

// TestHealthNATS: /healthz lists the NATS connection; not connected past
// the grace period is a 503.
func TestHealthNATS(t *testing.T) {
	f := newFixture(t, natsOnlyConfig)
	l := f.live(t)
	var mu sync.Mutex
	up, since := false, time.Time{}
	l.NATS = func() (bool, time.Time) { mu.Lock(); defer mu.Unlock(); return up, since }

	if code, _, body := getHealth(t, l, http.MethodGet, "/healthz"); code != http.StatusOK || field(t, body, "nats.connected") != false || field(t, body, "nats.since") != nil {
		t.Errorf("within the grace period: %d %v", code, body)
	}
	l.started = time.Now().Add(-time.Minute)
	if code, _, _ := getHealth(t, l, http.MethodGet, "/healthz"); code != http.StatusServiceUnavailable {
		t.Errorf("NATS down past the grace period: %d, want 503", code)
	}
	mu.Lock()
	up, since = true, time.Now()
	mu.Unlock()
	code, _, body := getHealth(t, l, http.MethodGet, "/healthz")
	if code != http.StatusOK || field(t, body, "nats.connected") != true {
		t.Errorf("NATS up: %d %v", code, body)
	}
	if _, ok := field(t, body, "nats.since").(string); !ok {
		t.Errorf("nats.since = %v", field(t, body, "nats.since"))
	}

	// Without a nats: block, /healthz has no nats key.
	g := newFixture(t, strings.Replace(exampleConfig(t), "enabled: true ", "enabled: false ", 1))
	_, _, body = getHealth(t, g.live(t), http.MethodGet, "/healthz")
	if _, ok := body["nats"]; ok {
		t.Errorf("nats without a nats: block: %v", body)
	}
}

type fakeIngress struct {
	mu      sync.Mutex
	applied []*config.Config
	err     error
}

func (f *fakeIngress) Apply(c *config.Config) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.applied = append(f.applied, c)
	return nil
}

// TestReloadAppliesIngress: a valid reload hands its config to the
// ingress; one the ingress cannot run is a failed reload; a change to
// the nats: block is a restart-only warning.
func TestReloadAppliesIngress(t *testing.T) {
	f := newFixture(t, natsOnlyConfig)
	logs := captureLogs(f.srv)
	l := f.live(t)
	ing := &fakeIngress{}
	l.Ingress = ing

	write(t, f.path, strings.Replace(natsOnlyConfig, "subject: notify.*", "subject: notify.>", 1))
	if err := l.Reload(); err != nil {
		t.Fatal(err)
	}
	if len(ing.applied) != 1 || ing.applied[0].Endpoints[0].NATS.Subject != "notify.>" {
		t.Errorf("applied %v", ing.applied)
	}

	ing.err = errors.New("no such machine")
	write(t, f.path, strings.Replace(natsOnlyConfig, "nats://127.0.0.1:1", "nats://127.0.0.1:2", 1))
	if err := l.Reload(); err == nil {
		t.Fatal("a reload the ingress refused succeeded")
	}
	if _, err := l.ConfigState(); err == nil {
		t.Error("/healthz does not report the failed reload")
	}

	ing.err = nil
	if err := l.Reload(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), `"key":"nats"`) {
		t.Errorf("no restart-only warning for nats:\n%s", logs)
	}
}
