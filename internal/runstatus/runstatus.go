// Package runstatus answers one run's status, as a status endpoint does
// (SPEC.md §4): what `decree status <id> --format json` prints, passed
// through unchanged. It is the one place decree-go runs decree for a
// request, read-only.
package runstatus

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"time"
)

// DefaultTimeout bounds one `decree status`.
const DefaultTimeout = 10 * time.Second

// ErrNotFound is a run decree does not have.
var ErrNotFound = errors.New("no such run")

// queuedStatus is the status of a message no run has claimed yet.
const queuedStatus = "queued"

// Queued is what decree's status says of a message still in inbox/.
type Queued struct {
	// Position is its place among its machine's messages; 1 runs next.
	Position int
	// Held is whether a file in .decree/attention/ holds its machine, so it
	// does not run until the file goes.
	Held bool
}

// QueuedOf reads a Status answer: ok is whether it is a queued message's
// rather than a run's.
func QueuedOf(out []byte) (q Queued, ok bool) {
	var v struct {
		Status   string `json:"status"`
		Position int    `json:"position"`
		Held     bool   `json:"held"`
	}
	if err := json.Unmarshal(out, &v); err != nil || v.Status != queuedStatus {
		return Queued{}, false
	}
	return Queued{Position: v.Position, Held: v.Held}, true
}

// maxReason bounds the part of decree's stderr an error carries, for the
// log.
const maxReason = 200

// Runner runs `decree status` in a project.
type Runner struct {
	// Decree is the decree binary.
	Decree string
	// ProjectDir is the directory holding .decree/, where decree runs.
	ProjectDir string
	// Timeout bounds each call; DefaultTimeout when zero.
	Timeout time.Duration
}

// Status is `decree status --format json -- <id>`'s stdout: one run's
// status as decree's schema/v1/cli/status.schema.json describes it,
// unchanged, or that of a message still queued (QueuedOf). decree 0.6.3
// has no status for one, and answers it as unknown. An unknown run is
// ErrNotFound: decree prints nothing on
// stdout, `error: no run <id> in .decree/runs/` on stderr and exits 1, as
// that schema documents. Anything else that is not a JSON document on
// stdout with exit code 0 is an error naming why, for the log.
//
// The id follows --, so one that starts with - is never read as an
// option.
func (r Runner) Status(ctx context.Context, id string) ([]byte, error) {
	timeout := r.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, r.Decree, "status", "--format", "json", "--", id)
	cmd.Dir = r.ProjectDir
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	cmd.WaitDelay = time.Second
	err := cmd.Run()
	if ctx.Err() != nil {
		return nil, fmt.Errorf("decree status: no answer within %s", timeout)
	}
	if err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) && ee.ExitCode() == 1 && stdout.Len() == 0 &&
			strings.TrimSpace(stderr.String()) == notFoundMessage(id) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("decree status: %w: %s", err, reason(stderr.String()))
	}
	out := stdout.Bytes()
	if !json.Valid(out) {
		return nil, errors.New("decree status: stdout is not a JSON document")
	}
	return out, nil
}

// notFoundMessage is what decree prints on stderr for an unknown run.
func notFoundMessage(id string) string {
	return "error: no run " + id + " in .decree/runs/"
}

// reason is the first line of decree's stderr, bounded.
func reason(stderr string) string {
	line, _, _ := strings.Cut(strings.TrimSpace(stderr), "\n")
	if len(line) > maxReason {
		line = line[:maxReason] + "…"
	}
	if line == "" {
		return "no message"
	}
	return line
}
