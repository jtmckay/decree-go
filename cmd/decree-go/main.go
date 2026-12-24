// Command decree-go is the HTTP front door of a decree project (SPEC.md).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
	"time"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/daemon"
	"github.com/jtmckay/decree-go/internal/decreesock"
	"github.com/jtmckay/decree-go/internal/natsegress"
	"github.com/jtmckay/decree-go/internal/natsingress"
	"github.com/jtmckay/decree-go/internal/server"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run is main without the process: it returns the exit code.
func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("decree-go", flag.ContinueOnError)
	fs.SetOutput(stderr)
	configPath := fs.String("config", config.DefaultConfigPath, "the config file")
	check := fs.Bool("check", false, "validate the config and exit")
	healthcheck := fs.Bool("healthcheck", false, "request GET /healthz on the listen address; exit 0 on 200, 1 otherwise")
	showVersion := fs.Bool("version", false, "print the version and exit")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "decree-go: unexpected arguments: %v\n", fs.Args())
		return 2
	}
	switch {
	case *showVersion:
		fmt.Fprintf(stdout, "decree-go %s\n", buildVersion())
		return 0
	case *check && *healthcheck:
		fmt.Fprintln(stderr, "decree-go: -check and -healthcheck cannot be combined")
		return 2
	case *check:
		return runCheck(*configPath, stdout, stderr)
	case *healthcheck:
		return runHealthcheck(*configPath, stdout, stderr)
	}
	return runServe(*configPath, stderr)
}

// version is decree-go's version when set at link time, as in
//
//	go build -ldflags "-X main.version=v1.0.0" ./cmd/decree-go
var version string

// buildVersion is the linker's version if set, else the module version
// that `go install …@version` records, else the VCS revision of a build
// from a checkout, else "devel".
func buildVersion() string {
	if version != "" {
		return version
	}
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "devel"
	}
	return versionOf(info)
}

func versionOf(info *debug.BuildInfo) string {
	if v := info.Main.Version; v != "" && v != "(devel)" {
		return v
	}
	var rev, modified string
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			rev = s.Value
		case "vcs.modified":
			modified = s.Value
		}
	}
	if rev == "" {
		return "devel"
	}
	if len(rev) > 12 {
		rev = rev[:12]
	}
	if modified == "true" {
		rev += "-dirty"
	}
	return "devel-" + rev
}

// runCheck is `decree-go -check`: SPEC.md §3, Validation.
func runCheck(path string, stdout, stderr io.Writer) int {
	c := loadValid(path, stderr)
	if c == nil {
		return 1
	}
	fmt.Fprintf(stdout, "config ok: %d endpoints\n", len(c.Endpoints))
	return 0
}

// loadValid loads and validates the config. On failure it lists every
// error on stderr and returns nil.
func loadValid(path string, stderr io.Writer) *config.Config {
	c, err := config.Load(path)
	if err != nil {
		fmt.Fprintf(stderr, "config invalid:\n  %v\n", err)
		return nil
	}
	if errs := config.Validate(c, config.Options{}); len(errs) > 0 {
		fmt.Fprintf(stderr, "config invalid: %d error(s)\n", len(errs))
		for _, e := range errs {
			fmt.Fprintf(stderr, "  %v\n", e)
		}
		return nil
	}
	return c
}

// runServe validates the config and, when the daemon is enabled, takes the
// project's lock and starts the daemon. It serves until SIGTERM or SIGINT,
// then finishes in-flight requests, and only then stops the daemon
// (SPEC.md §4, §5).
func runServe(path string, stderr io.Writer) int {
	// Before anything can fail: nothing serves until the config is valid.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	// The environment's settings are read once, here.
	openapi, err := config.OpenAPIEnabled()
	if err != nil {
		fmt.Fprintf(stderr, "decree-go: %v\n", err)
		return 1
	}
	c := loadValid(path, stderr)
	if c == nil {
		return 1
	}
	server.SetUmask()
	// One decree-go with a daemon per project (SPEC.md §5). A second
	// instance stops here, before it touches anything process-wide. Without
	// the daemon it writes nothing but inbox/, so .decree/ may be read-only.
	if c.Daemon.Enabled {
		lock, err := daemon.Acquire(c.ProjectDir)
		if err != nil {
			fmt.Fprintf(stderr, "decree-go: %v\n", err)
			return 1
		}
		defer lock.Unlock()
	}
	// Logs are JSON lines on stderr (SPEC.md §9).
	slog.SetDefault(slog.New(slog.NewJSONHandler(stderr, nil)))
	// Every write goes through decree's socket, on one connection that
	// lives until decree-go stops (SPEC.md §4).
	sock := decreesock.New(decreesock.Path(c.ProjectDir))
	sockCtx, stopSock := context.WithCancel(context.Background())
	sockDone := make(chan struct{})
	go func() { defer close(sockDone); sock.Run(sockCtx) }()
	defer func() { stopSock(); <-sockDone }()
	srv, err := server.New(c, server.Options{OpenAPI: openapi, Socket: sock})
	if err != nil {
		fmt.Fprintf(stderr, "decree-go: %v\n", err)
		return 1
	}
	live := server.NewLive(path, c, srv)
	srv.LogRoutes()

	// NATS endpoints fetch through one connection, opened when the
	// startup config has a nats: block (SPEC.md §15). Reloads apply to it.
	var ingress *natsingress.Ingress
	if c.NATS != nil {
		ingress, err = natsingress.New(c, sock, slog.Default())
		if err != nil {
			fmt.Fprintf(stderr, "decree-go: %v\n", err)
			return 1
		}
		if err := ingress.Apply(c); err != nil {
			fmt.Fprintf(stderr, "decree-go: %v\n", err)
			ingress.Stop(context.Background())
			return 1
		}
		live.NATS = ingress.State
		live.Ingress = ingress
	}
	// On SIGTERM the ingress stops fetching and finishes the emits already
	// sent, while HTTP finishes its requests, both before the daemon stops.
	ingressDone := make(chan struct{})
	go func() {
		defer close(ingressDone)
		if ingress == nil {
			return
		}
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), server.ShutdownTimeout)
		defer cancel()
		ingress.Stop(sctx)
	}()

	// NATS egress publishes decree's run events on its own socket and
	// NATS connections, so it never delays ingress or HTTP (SPEC.md §16).
	// It fails the start when no stream covers its subjects.
	egressDone := make(chan struct{})
	if c.NATS != nil && c.NATS.Egress != nil {
		eg, err := natsegress.New(ctx, c, decreesock.Path(c.ProjectDir), slog.Default())
		if err != nil {
			fmt.Fprintf(stderr, "decree-go: %v\n", err)
			stop()
			<-ingressDone
			return 1
		}
		go func() {
			defer close(egressDone)
			eg.Run(ctx) // stores the cursor a last time when ctx is done
			eg.Close()
		}()
	} else {
		close(egressDone)
	}

	// The MCP server follows decree's run events on its own connection to
	// the socket, for the sessions subscribed to a run (SPEC.md §17).
	mcpDone := make(chan struct{})
	if m := srv.MCP(); m != nil {
		go func() { defer close(mcpDone); m.Run(ctx) }()
	} else {
		close(mcpDone)
	}

	// The daemon starts after validation and before listening.
	var sup *daemon.Supervisor
	if c.Daemon.Enabled {
		sup = daemon.New(srv.Decree(), c.ProjectDir, c.Daemon.Interval.String())
		sup.GiveUp = daemon.OwnedElsewhere
		if err := sup.Start(); err != nil {
			fmt.Fprintf(stderr, "decree-go: %v\n", err)
			return 1
		}
		live.Daemon = func() server.DaemonState {
			st := sup.State()
			return server.DaemonState{Running: st.Running, PID: st.PID, Restarts: st.Restarts, Since: st.Since, GaveUp: st.GaveUp}
		}
	} else {
		slog.Info("daemon disabled")
	}
	code := listenAndServe(ctx, c, live, stderr)
	stop() // ends the ingress and egress too when listening failed
	<-ingressDone
	<-egressDone
	<-mcpDone
	if sup != nil {
		sup.Stop()
	}
	if code == 0 {
		slog.Info("stopped")
	}
	return code
}

// listenAndServe serves live, reloading the config on change (SPEC.md
// §8), until ctx is done and in-flight requests have finished.
func listenAndServe(ctx context.Context, c *config.Config, live *server.Live, stderr io.Writer) int {
	ln, err := net.Listen("tcp", c.Listen)
	if err != nil {
		fmt.Fprintf(stderr, "decree-go: %v\n", err)
		return 1
	}
	slog.Info("listening", "addr", ln.Addr().String(), "project", c.ProjectDir)
	reloads := make(chan struct{})
	rctx, stopReloads := context.WithCancel(ctx)
	go func() { defer close(reloads); live.Run(rctx) }()
	err = server.Serve(ctx, ln, live)
	stopReloads()
	<-reloads
	if err != nil {
		fmt.Fprintf(stderr, "decree-go: %v\n", err)
		return 1
	}
	return 0
}

// HealthcheckTimeout bounds the request of -healthcheck.
const HealthcheckTimeout = 5 * time.Second

// runHealthcheck is `decree-go -healthcheck` (SPEC.md §11): GET /healthz
// on the configured listen address, exit 0 on 200 and 1 otherwise. It
// prints the body, so a container's health log shows the state.
func runHealthcheck(path string, stdout, stderr io.Writer) int {
	c, err := config.Load(path)
	if err != nil {
		fmt.Fprintf(stderr, "decree-go: %v\n", err)
		return 1
	}
	u, err := healthURL(c.Listen)
	if err != nil {
		fmt.Fprintf(stderr, "decree-go: %v\n", err)
		return 1
	}
	client := &http.Client{Timeout: HealthcheckTimeout}
	resp, err := client.Get(u)
	if err != nil {
		fmt.Fprintf(stderr, "decree-go: healthcheck: %v\n", err)
		return 1
	}
	defer resp.Body.Close()
	io.Copy(stdout, io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode != http.StatusOK {
		fmt.Fprintf(stderr, "decree-go: healthcheck: %s\n", resp.Status)
		return 1
	}
	return 0
}

// healthURL is the /healthz URL of a listen address. A wildcard host is
// reached on loopback.
func healthURL(listen string) (string, error) {
	host, port, err := net.SplitHostPort(listen)
	if err != nil {
		return "", fmt.Errorf("listen %q: %w", listen, err)
	}
	switch ip := net.ParseIP(host); {
	case host == "":
		host = "127.0.0.1"
	case ip != nil && ip.IsUnspecified() && ip.To4() != nil:
		host = "127.0.0.1"
	case ip != nil && ip.IsUnspecified():
		host = "::1"
	}
	return (&url.URL{Scheme: "http", Host: net.JoinHostPort(host, port), Path: server.HealthRoute}).String(), nil
}
