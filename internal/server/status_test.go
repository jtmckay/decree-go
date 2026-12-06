package server

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"
)

const (
	statusRunID = "20261205T060511.812166Z-611573"
	// statusJSON is what the stub decree prints for statusRunID, in its
	// own layout, so a test sees it pass through unchanged.
	statusJSON = "{\n  \"events\": [\n    {\"seq\": 1, \"type\": \"transition\"}\n  ],\n  \"status\": \"done\"\n}\n"
)

// statusConfig is the example's status endpoint, alone.
const statusConfig = `project: .
daemon: { enabled: false }
limits: { rate_max: 60, rate_fail_max: 10 }
endpoints:
  - path: /runs/{id}
    action: status
    secret_env: DECREE_GO_READ_SECRET
    patterns: { id: '[0-9]{8}T[0-9]{6}\.[0-9]{6}Z-[0-9a-f]{6}' }
    status: { run: "{{id}}" }
`

// TestAcceptanceStatus is the first acceptance criterion of 15: a status
// endpoint answers a run that exists with 200 and decree status's output
// unchanged, and an id with no run with 404.
func TestAcceptanceStatus(t *testing.T) {
	f := newFixture(t, statusConfig)
	f.stub.SetStatus(t, statusRunID, statusJSON)

	rec := f.do(t, get("/runs/"+statusRunID, readSecret))
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d, body %s; want 200", rec.Code, rec.Body)
	}
	if got := rec.Body.String(); got != statusJSON {
		t.Errorf("body = %q, want decree status's output unchanged %q", got, statusJSON)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	calls := f.stub.Calls(t)
	if last := calls[len(calls)-1]; last != "cwd="+f.proj+" status --format json -- "+statusRunID {
		t.Errorf("last decree call = %q", last)
	}

	unknown := "20991205T060511.812166Z-aaaaaa"
	rec = f.do(t, get("/runs/"+unknown, readSecret))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown run: status %d, body %s; want 404", rec.Code, rec.Body)
	}
	if msg := errorBody(t, rec); msg != "no such run" {
		t.Errorf("unknown run: error %q", msg)
	}
}

func TestStatusMethods(t *testing.T) {
	f := newFixture(t, statusConfig)
	f.stub.SetStatus(t, statusRunID, statusJSON)

	rec := f.do(t, req{method: http.MethodHead, path: "/runs/" + statusRunID, bearer: readSecret})
	if rec.Code != http.StatusOK || rec.Body.Len() != 0 {
		t.Errorf("HEAD: status %d, body %q; want 200 and no body", rec.Code, rec.Body)
	}
	if ct, cl := rec.Header().Get("Content-Type"), rec.Header().Get("Content-Length"); ct != "application/json" || cl != "79" {
		t.Errorf("HEAD: Content-Type %q, Content-Length %q", ct, cl)
	}
	if len(statusJSON) != 79 {
		t.Fatalf("statusJSON is %d bytes; fix the test", len(statusJSON))
	}

	for _, m := range []string{http.MethodPost, http.MethodPut, http.MethodDelete} {
		rec := f.do(t, req{method: m, path: "/runs/" + statusRunID, bearer: readSecret})
		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s: status %d, want 405", m, rec.Code)
		}
		if allow := rec.Header().Get("Allow"); allow != "GET, HEAD" {
			t.Errorf("%s: Allow = %q", m, allow)
		}
	}

	// Authentication first, then the parameter's pattern.
	if rec := f.do(t, get("/runs/"+statusRunID, wrongBearer)); rec.Code != http.StatusUnauthorized {
		t.Errorf("wrong bearer: %d, want 401", rec.Code)
	}
	if rec := f.do(t, get("/runs/--cron", readSecret)); rec.Code != http.StatusBadRequest {
		t.Errorf("id outside its pattern: %d, want 400", rec.Code)
	}
}

// TestStatusFailure: a failure to run decree is a 500, with the reason
// logged with the route and never the id.
func TestStatusFailure(t *testing.T) {
	f := newFixture(t, statusConfig)
	var logs bytes.Buffer
	f.srv.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	f.stub.SetStatus(t, statusRunID, statusJSON)
	f.stub.FailStatus(t, "error: disk on fire")

	rec := f.do(t, get("/runs/"+statusRunID, readSecret))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status %d, body %s; want 500", rec.Code, rec.Body)
	}
	if msg := errorBody(t, rec); msg != statusFailed {
		t.Errorf("error %q", msg)
	}
	var found bool
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		var r map[string]any
		if json.Unmarshal([]byte(line), &r) != nil || r["msg"] != "status failed" {
			continue
		}
		found = true
		if r["route"] != "/runs/{id}" || !strings.Contains(r["reason"].(string), "disk on fire") {
			t.Errorf("record %v", r)
		}
	}
	if !found {
		t.Errorf("no status failed record in %s", logs.String())
	}
	if strings.Contains(logs.String(), statusRunID) {
		t.Errorf("the run id was logged: %s", logs.String())
	}

	// No answer in time is a 500 too.
	f.stub.FailStatus(t, "")
	f.srv.StatusTimeout = time.Nanosecond
	if rec := f.do(t, get("/runs/"+statusRunID, readSecret)); rec.Code != http.StatusInternalServerError {
		t.Errorf("timeout: %d, want 500", rec.Code)
	}
}

// TestStatusBudget: an unknown run's 404 spends from the authenticated
// budget, not the failure budget.
func TestStatusBudget(t *testing.T) {
	cfg := strings.Replace(statusConfig, "rate_max: 60, rate_fail_max: 10", "rate_max: 2, rate_fail_max: 1", 1)
	f := newFixture(t, cfg)
	f.clock()
	f.stub.SetStatus(t, statusRunID, statusJSON)
	for i, tc := range []struct {
		id   string
		want int
	}{
		{"20991205T060511.812166Z-aaaaaa", http.StatusNotFound},
		{statusRunID, http.StatusOK},
		{statusRunID, http.StatusTooManyRequests},
	} {
		if rec := f.do(t, get("/runs/"+tc.id, readSecret)); rec.Code != tc.want {
			t.Errorf("request %d: %d, want %d", i+1, rec.Code, tc.want)
		}
	}
	if rec := f.do(t, get("/runs/"+statusRunID, wrongBearer)); rec.Code != http.StatusUnauthorized {
		t.Errorf("wrong bearer: %d, want 401: the failure budget is untouched", rec.Code)
	}
}
