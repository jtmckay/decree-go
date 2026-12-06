package runstatus_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jtmckay/decree-go/internal/decreetest"
	"github.com/jtmckay/decree-go/internal/runstatus"
)

const runID = "20261205T060511.812166Z-611573"

// runJSON is what decree status <id> --format json prints for a run, its
// own layout kept, so a test sees whether it passed through unchanged.
const runJSON = "{\n  \"events\": [],\n  \"id\": \"" + runID + "\",\n  \"status\": \"done\"\n}\n"

func runner(t *testing.T) (runstatus.Runner, *decreetest.Stub) {
	t.Helper()
	stub := decreetest.New(t)
	return runstatus.Runner{Decree: stub.Path, ProjectDir: t.TempDir()}, stub
}

func TestStatus(t *testing.T) {
	r, stub := runner(t)
	stub.SetStatus(t, runID, runJSON)
	got, err := r.Status(context.Background(), runID)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != runJSON {
		t.Errorf("status = %q, want decree's output unchanged %q", got, runJSON)
	}
	calls := stub.Calls(t)
	want := "cwd=" + r.ProjectDir + " status --format json -- " + runID
	if len(calls) != 1 || calls[0] != want {
		t.Errorf("calls = %q, want [%q]", calls, want)
	}
}

func TestStatusUnknown(t *testing.T) {
	r, _ := runner(t)
	for _, id := range []string{"20991205T060511.812166Z-aaaaaa", "--cron"} {
		if _, err := r.Status(context.Background(), id); !errors.Is(err, runstatus.ErrNotFound) {
			t.Errorf("%s: err = %v, want ErrNotFound", id, err)
		}
	}
}

func TestStatusFailure(t *testing.T) {
	r, stub := runner(t)
	stub.SetStatus(t, runID, runJSON)
	stub.FailStatus(t, "error: not inside a decree project (run `decree init` first)")
	_, err := r.Status(context.Background(), runID)
	if err == nil || errors.Is(err, runstatus.ErrNotFound) || !strings.Contains(err.Error(), "not inside a decree project") {
		t.Errorf("err = %v, want a failure naming decree's reason", err)
	}

	stub.FailStatus(t, "")
	stub.SetStatus(t, runID, "not json")
	if _, err := r.Status(context.Background(), runID); err == nil || !strings.Contains(err.Error(), "not a JSON document") {
		t.Errorf("err = %v, want stdout not JSON", err)
	}

	r.Decree = filepath.Join(t.TempDir(), "missing")
	if _, err := r.Status(context.Background(), runID); err == nil || errors.Is(err, runstatus.ErrNotFound) {
		t.Errorf("missing decree: err = %v, want a failure", err)
	}
}

func TestStatusTimeout(t *testing.T) {
	dir := t.TempDir()
	slow := filepath.Join(dir, "decree")
	if err := os.WriteFile(slow, []byte("#!/bin/sh\nexec sleep 5\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	r := runstatus.Runner{Decree: slow, ProjectDir: dir, Timeout: 100 * time.Millisecond}
	start := time.Now()
	_, err := r.Status(context.Background(), runID)
	if err == nil || !strings.Contains(err.Error(), "no answer within") {
		t.Errorf("err = %v, want a timeout", err)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Errorf("took %s", d)
	}
}
