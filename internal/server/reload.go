package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jtmckay/decree-go/internal/config"
)

// Reload timings of SPEC.md §8.
const (
	// DefaultPollInterval is how often the modification times of the
	// config file and its machines' machine.yml files are checked. Polling, not watching: editors and bind mounts
	// replace the inode.
	DefaultPollInterval = 2 * time.Second
	// DefaultSettle is the wait after a change is seen, so a half-written
	// file is never read.
	DefaultSettle = 300 * time.Millisecond
	// DefaultRetryInterval is how often a config whose reload failed is
	// tried again while no watched file changes: what it lacked may be
	// something else, such as a decree binary that was not there yet.
	DefaultRetryInterval = 30 * time.Second
)

// Live serves the route table of the current config, and swaps it when
// the config file, or the machine.yml of a machine it names, changes
// (SPEC.md §8). It is an http.Handler.
type Live struct {
	// PollInterval, Settle and RetryInterval are the reload timings; set
	// them before Run.
	PollInterval  time.Duration
	Settle        time.Duration
	RetryInterval time.Duration
	// Logger receives the reload records.
	Logger *slog.Logger
	// Daemon reports the supervised daemon for /healthz; set it before
	// serving. While it is nil an enabled daemon counts as not running.
	Daemon func() DaemonState
	// NATS reports the NATS connection for /healthz, nil when the startup
	// config has no nats: block.
	NATS func() (connected bool, since time.Time)
	// Ingress runs the NATS endpoints; a reload applies the new config to
	// it. nil when the startup config has no nats: block.
	Ingress Ingress

	path string
	cur  atomic.Pointer[Server]

	// mu serializes reloads and guards the fields below.
	mu sync.Mutex
	// boot is the startup config: its listen, project and daemon.* are the
	// ones in effect until a restart.
	boot *config.Config
	// last is the last valid config, as written in the file.
	last     *config.Config
	loadedAt time.Time
	// lastErr is why the last reload failed, or nil once a config loads.
	lastErr error
	// seen is the state of each watched file, by path, when it was last
	// read: the config, and the machine.yml of each machine it names.
	seen map[string]fileStamp
	// triedAt is when the config was last loaded, whether it was taken.
	triedAt time.Time
	// started is when serving began: the start of daemon.grace.
	started time.Time
}

// Ingress is what a reload hands the NATS endpoints of a valid config.
type Ingress interface {
	Apply(c *config.Config) error
}

// NewLive serves s, built from c, which was loaded from path.
func NewLive(path string, c *config.Config, s *Server) *Live {
	l := &Live{
		PollInterval:  DefaultPollInterval,
		Settle:        DefaultSettle,
		RetryInterval: DefaultRetryInterval,
		Logger:        s.Logger,
		path:          path,
		boot:          c,
		last:          c,
		loadedAt:      time.Now(),
		triedAt:       time.Now(),
		started:       time.Now(),
	}
	l.seen = map[string]fileStamp{path: stampOf(path)}
	l.watchMachines(c)
	s.health = l.health
	l.cur.Store(s)
	return l
}

// ServeHTTP serves r on the route table current when it arrives; a reload
// during the request does not change the table it finishes on.
func (l *Live) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	l.cur.Load().ServeHTTP(w, r)
}

// Server returns the current route table.
func (l *Live) Server() *Server {
	return l.cur.Load()
}

// ConfigState returns when the current config was loaded and, when the
// last reload failed, why. /healthz reports it (SPEC.md §7).
func (l *Live) ConfigState() (loadedAt time.Time, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.loadedAt, l.lastErr
}

// Run polls the config file and its machines' machine.yml files until ctx
// is done, and reloads the config after each change. A config whose reload
// failed is also tried again every RetryInterval.
func (l *Live) Run(ctx context.Context) {
	tick := time.NewTicker(l.PollInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		l.mu.Lock()
		changed := l.changed()
		retry := l.lastErr != nil && time.Since(l.triedAt) >= l.RetryInterval
		l.mu.Unlock()
		if !changed {
			if retry {
				_ = l.reload(true)
			}
			continue
		}
		settle := time.NewTimer(l.Settle)
		select {
		case <-ctx.Done():
			settle.Stop()
			return
		case <-settle.C:
		}
		// The error is logged and recorded by Reload.
		_ = l.Reload()
	}
}

// changed reports whether a watched file is not as it was last read. l.mu
// is held.
func (l *Live) changed() bool {
	for path, st := range l.seen {
		if stampOf(path) != st {
			return true
		}
	}
	return false
}

// watchMachines watches the machine.yml of each machine c names, in c's
// project and in the running one, in place of those watched before. A file
// that is not there is watched too, for when it is. l.mu is held, or l is
// not yet shared.
func (l *Live) watchMachines(c *config.Config) {
	seen := map[string]fileStamp{l.path: l.seen[l.path]}
	for _, dir := range []string{c.ProjectDir, l.boot.ProjectDir} {
		for _, m := range c.Machines() {
			f := config.MachineFile(dir, m)
			seen[f] = stampOf(f)
		}
	}
	l.seen = seen
}

// Reload loads and validates the config file, and on success swaps the
// route table. On failure the old one keeps serving, and the error is
// logged and recorded until a valid config loads.
func (l *Live) Reload() error { return l.reload(false) }

// reload is Reload; retry is whether nothing watched changed since the
// config last failed, so that the same error is not logged again.
func (l *Live) reload(retry bool) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.triedAt = time.Now()
	// Each file is stamped before it is read: a change in between is seen
	// by the next poll.
	for path := range l.seen {
		l.seen[path] = stampOf(path)
	}

	c, err := config.Load(l.path)
	if err != nil {
		return l.fail(err, retry)
	}
	l.watchMachines(c)
	// Step 7 runs decree, so only when the decree or the project changed.
	opts := config.Options{SkipDecree: c.Decree == l.last.Decree && c.ProjectDir == l.last.ProjectDir}
	if errs := config.Validate(c, opts); errs != nil {
		return l.fail(errs, retry)
	}
	serving := c
	if c.ProjectDir != l.boot.ProjectDir {
		// project takes effect only on restart: the new config is valid
		// for its own project, and must also be for the one being served.
		cp := *c
		cp.Project, cp.ProjectDir = l.boot.Project, l.boot.ProjectDir
		if errs := config.Validate(&cp, config.Options{SkipDecree: true}); errs != nil {
			return l.fail(fmt.Errorf("in the running project %s: %w", cp.ProjectDir, errs), retry)
		}
		serving = &cp
	}

	old := l.cur.Load()
	serving = l.servedMCP(serving, old)
	next, err := newServer(serving, old.budgets, old.opts)
	if err != nil {
		return l.fail(err, retry)
	}
	next.EmitTimeout = old.EmitTimeout
	next.Logger = old.Logger
	next.health = old.health
	if l.Ingress != nil {
		// Before the swap: a config whose NATS endpoints cannot run is
		// not taken, as one whose routes cannot be built.
		if err := l.Ingress.Apply(serving); err != nil {
			return l.fail(err, retry)
		}
	} else if serving.HasNATSEndpoints() {
		l.Logger.Warn("NATS endpoints need the nats: block at startup; they start on restart")
	}
	old.budgets.setLimits(serving.Limits)
	l.cur.Store(next)
	next.activateMCP()

	l.last = c
	l.loadedAt = time.Now()
	l.lastErr = nil
	l.Logger.Info("config reloaded", "config", c.File, "endpoints", len(c.Endpoints))
	next.LogRoutes()
	l.warnRestartOnly(c)
	return nil
}

// servedMCP is c with the mcp: block that serves: the MCP endpoint
// stays at the startup config's mcp.path until a restart, and an mcp:
// block added or removed takes effect only on restart (SPEC.md §17),
// so a removed one keeps the block that serves now. Its secret and
// reply machines, and the tools, follow the reload.
func (l *Live) servedMCP(c *config.Config, old *Server) *config.Config {
	b := l.boot.MCP
	if (b == nil) == (c.MCP == nil) && (b == nil || b.Path == c.MCP.Path) {
		return c
	}
	cp := *c
	switch {
	case b == nil:
		cp.MCP = nil
	case c.MCP == nil:
		served := *old.servingMCP
		cp.MCP = &served
	default:
		m := *c.MCP
		m.Path = b.Path
		cp.MCP = &m
	}
	return &cp
}

// fail records and logs every error of a failed reload. A retry that fails
// as the last one did is not logged again.
func (l *Live) fail(err error, retry bool) error {
	same := l.lastErr != nil && l.lastErr.Error() == err.Error()
	l.lastErr = err
	if retry && same {
		return err
	}
	var errs config.Errors
	if errors.As(err, &errs) {
		for _, e := range errs {
			l.Logger.Error("config reload failed; keeping the old config", "config", l.path, "error", e.Error())
		}
	} else {
		l.Logger.Error("config reload failed; keeping the old config", "config", l.path, "error", err.Error())
	}
	return err
}

// warnRestartOnly warns about each key of c that differs from the one in
// effect and that takes effect only on restart (SPEC.md §8).
func (l *Live) warnRestartOnly(c *config.Config) {
	b := l.boot
	for _, k := range []struct {
		key     string
		changed bool
	}{
		{"listen", c.Listen != b.Listen},
		{"project", c.ProjectDir != b.ProjectDir},
		{"daemon.enabled", c.Daemon.Enabled != b.Daemon.Enabled},
		{"daemon.interval", c.Daemon.Interval != b.Daemon.Interval},
		{"nats", !reflect.DeepEqual(natsConn(c.NATS), natsConn(b.NATS))},
		{"nats.egress", !reflect.DeepEqual(natsEgress(c.NATS), natsEgress(b.NATS))},
		{"mcp", (c.MCP == nil) != (b.MCP == nil)},
		{"mcp.path", c.MCP != nil && b.MCP != nil && c.MCP.Path != b.MCP.Path},
	} {
		if k.changed {
			l.Logger.Warn("config key changed; it takes effect only on restart", "key", k.key)
		}
	}
}

// natsConn is the nats: connection block without its egress, nil when
// absent.
func natsConn(n *config.NATS) *config.NATS {
	if n == nil {
		return nil
	}
	cp := *n
	cp.Egress = nil
	return &cp
}

// natsEgress is the nats.egress block, nil when absent.
func natsEgress(n *config.NATS) *config.NATSEgress {
	if n == nil {
		return nil
	}
	return n.Egress
}

// fileStamp is what polling compares: a changed modification time or
// size, or the file appearing or disappearing, is a change.
type fileStamp struct {
	exists bool
	mod    int64
	size   int64
}

func stampOf(path string) fileStamp {
	st, err := os.Stat(path)
	if err != nil {
		return fileStamp{}
	}
	return fileStamp{exists: true, mod: st.ModTime().UnixNano(), size: st.Size()}
}
