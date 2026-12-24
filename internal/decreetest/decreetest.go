// Package decreetest provides test doubles of decree 0.6.3 (SPEC.md §12):
// a stub `decree` executable, a shell script in a temp directory that
// answers --version, check, daemon and status <id> --format json, records every call and answers from
// files that a test can change at any time; and a stub of the daemon's
// socket (ServeSocket), which every emit and reply goes through.
package decreetest

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// ValidCheck is `decree check --format json` for a valid project.
const ValidCheck = `{"errors":[],"valid":true,"warnings":[]}`

// InvalidCheck is `decree check --format json` for a project with one
// error, as decree 0.6 prints it (schema/v1/cli/check.schema.json).
const InvalidCheck = `{"errors":[{"file":"machines/bad/machine.yml","line":1,"message":"missing field ` + "`description`" + `","rule":null}],"valid":false,"warnings":[]}`

// Stub is a stub decree in Dir.
type Stub struct {
	// Dir holds the script, its answers and its records.
	Dir string
	// Path is the stub executable, named decree.
	Path string
}

const script = `#!/bin/sh
d=$(dirname "$0")
{ printf 'cwd=%s' "$PWD"; for a in "$@"; do printf ' %s' "$a"; done; printf '\n'; } >> "$d/calls.log"
case "$1" in
--version|-v)
	cat "$d/version"
	exit 0
	;;
check)
	cat "$d/check.json"
	code=$(cat "$d/check.exit")
	if [ "$code" != 0 ]; then echo "error: decree check found errors" >&2; fi
	exit "$code"
	;;
daemon)
	if [ "$(cat "$d/daemon.term")" = ignore ]; then
		trap '' TERM
	else
		trap 'echo "term $$ $(date +%s.%N)" >> "$d/events.log"; exit 0' TERM
	fi
	if [ -e "$d/daemon.conflict" ]; then
		cat "$d/daemon.conflict" >&2
		exit 75
	fi
	echo "start $$ $(date +%s.%N)" >> "$d/events.log"
	echo "daemon $$ polling"
	echo "daemon $$ warning" >&2
	ticks=$(cat "$d/daemon.ticks")
	n=0
	while :; do
		if [ -e "$d/daemon.exit" ]; then
			code=$(cat "$d/daemon.exit")
			rm -f "$d/daemon.exit"
			echo "exit $$ $(date +%s.%N)" >> "$d/events.log"
			exit "$code"
		fi
		if [ -n "$ticks" ] && [ "$n" -ge "$ticks" ]; then
			echo "exit $$ $(date +%s.%N)" >> "$d/events.log"
			exit 3
		fi
		sleep 0.05
		n=$((n + 1))
	done
	;;
status)
	shift
	id=""
	prev=""
	for a in "$@"; do
		case "$a" in
		--format|--) ;;
		json) [ "$prev" = --format ] || id="$a" ;;
		*) id="$a" ;;
		esac
		prev="$a"
	done
	if [ -e "$d/status.fail" ]; then
		cat "$d/status.fail" >&2
		exit 2
	fi
	if [ -n "$id" ] && [ -f "$d/status/$id.json" ]; then
		cat "$d/status/$id.json"
		exit 0
	fi
	echo "error: no run $id in .decree/runs/" >&2
	exit 1
	;;
esac
echo "error: the stub does not implement $1" >&2
exit 2
`

// New writes a stub decree that reports version 0.6.3 and a valid project.
// It does not implement emit or reply: decree-go sends those to the socket.
func New(t testing.TB) *Stub {
	t.Helper()
	dir := t.TempDir()
	s := &Stub{Dir: dir, Path: filepath.Join(dir, "decree")}
	if err := os.WriteFile(s.Path, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	s.SetVersion(t, "decree 0.6.3")
	s.SetCheck(t, ValidCheck, 0)
	s.write(t, "daemon.term", "")
	s.write(t, "daemon.ticks", "")
	return s
}

func lines(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(strings.TrimSuffix(s, "\n"), "\n")
}

// SetDaemonLife makes each `decree daemon` exit with status 3 after
// about d; 0 means it runs until stopped.
func (s *Stub) SetDaemonLife(t testing.TB, d time.Duration) {
	t.Helper()
	ticks := ""
	if d > 0 {
		ticks = strconv.FormatInt(int64(d/(50*time.Millisecond)), 10)
	}
	s.write(t, "daemon.ticks", ticks)
}

// SetDaemonIgnoreTerm makes `decree daemon` ignore SIGTERM, so only
// SIGKILL stops it. Otherwise it records the SIGTERM and exits 0.
func (s *Stub) SetDaemonIgnoreTerm(t testing.TB, ignore bool) {
	t.Helper()
	v := ""
	if ignore {
		v = "ignore"
	}
	s.write(t, "daemon.term", v)
}

// ConflictDaemon makes each `decree daemon` exit 75 at once, as decree's
// does when another daemon runs the project's machines.
func (s *Stub) ConflictDaemon(t testing.TB) {
	t.Helper()
	s.write(t, "daemon.conflict", "error: another daemon owns this project: pid 4242; it runs every machine, and this one would run every machine. Stop it, or give each its own machines with --machine (docs/reference/cli.md, Several processes)\n")
}

// ExitDaemon makes the running `decree daemon` exit with code, within
// about 50 ms.
func (s *Stub) ExitDaemon(t testing.TB, code int) {
	t.Helper()
	tmp := filepath.Join(s.Dir, "daemon.exit.tmp")
	if err := os.WriteFile(tmp, []byte(strconv.Itoa(code)+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, filepath.Join(s.Dir, "daemon.exit")); err != nil {
		t.Fatal(err)
	}
}

// Event is one line of the stub's event log, which orders what the
// daemons did: "start <pid> <time>" (a daemon is ready, its SIGTERM
// handling in place), "exit <pid> <time>" and "term <pid> <time>" (a
// daemon got SIGTERM).
type Event struct {
	Kind string
	PID  int
	// Time is when it happened, for the daemon's events.
	Time time.Time
}

// Events returns the event log, in order.
func (s *Stub) Events(t testing.TB) []Event {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(s.Dir, "events.log"))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var out []Event
	for _, l := range lines(string(raw)) {
		f := strings.Fields(l)
		if len(f) < 2 {
			t.Fatalf("stub event %q", l)
		}
		e := Event{Kind: f[0]}
		e.PID, _ = strconv.Atoi(f[1])
		if len(f) > 2 {
			sec, err := strconv.ParseFloat(f[2], 64)
			if err != nil {
				t.Fatalf("stub event %q: %v", l, err)
			}
			e.Time = time.Unix(0, int64(sec*1e9))
		}
		out = append(out, e)
	}
	return out
}

// DaemonEvents returns the events of kind among Events.
func (s *Stub) DaemonEvents(t testing.TB, kind string) []Event {
	t.Helper()
	var out []Event
	for _, e := range s.Events(t) {
		if e.Kind == kind {
			out = append(out, e)
		}
	}
	return out
}

// SetVersion sets what `decree --version` prints.
func (s *Stub) SetVersion(t testing.TB, out string) {
	t.Helper()
	s.write(t, "version", out+"\n")
}

// SetStatus makes `decree status <id> --format json` print out, as for
// a run that exists. Any other id is unknown: decree's error on stderr,
// nothing on stdout, exit code 1.
func (s *Stub) SetStatus(t testing.TB, id, out string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(s.Dir, "status"), 0o755); err != nil {
		t.Fatal(err)
	}
	s.write(t, filepath.Join("status", id+".json"), out)
}

// FailStatus makes every `decree status` print msg on stderr and exit 2,
// as a failure other than an unknown run does; "" undoes it.
func (s *Stub) FailStatus(t testing.TB, msg string) {
	t.Helper()
	p := filepath.Join(s.Dir, "status.fail")
	if msg == "" {
		if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		return
	}
	s.write(t, "status.fail", msg+"\n")
}

// SetCheck sets what `decree check` prints on stdout and its exit code.
func (s *Stub) SetCheck(t testing.TB, out string, exit int) {
	t.Helper()
	s.write(t, "check.json", out+"\n")
	s.write(t, "check.exit", strconv.Itoa(exit)+"\n")
}

// Calls returns one line per call: "cwd=<dir> <args...>".
func (s *Stub) Calls(t testing.TB) []string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(s.Dir, "calls.log"))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimRight(string(raw), "\n"), "\n")
}

// OnPath puts the stub first on PATH for the rest of the test.
func (s *Stub) OnPath(t testing.TB) {
	t.Helper()
	t.Setenv("PATH", s.Dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func (s *Stub) write(t testing.TB, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(s.Dir, name), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}
