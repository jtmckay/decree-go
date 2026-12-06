//go:build unix

package main

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/decreetest"
)

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

// projectSocket serves the stub of decree's socket in the project of
// the config at path.
func projectSocket(t *testing.T, path string) *decreetest.Socket {
	t.Helper()
	return decreetest.ServeSocket(t, filepath.Dir(path))
}

// TestServeUntilSIGTERM runs decree-go on the example config: it listens
// on DECREE_GO_LISTEN, queues through decree's socket without running
// decree, and on SIGTERM finishes the in-flight request before it exits 0.
func TestServeUntilSIGTERM(t *testing.T) {
	path, stub := exampleProject(t)
	sock := projectSocket(t, path)
	sock.SetDelay("emit", time.Second)
	addr := freeAddr(t)
	t.Setenv("DECREE_GO_LISTEN", addr)

	exited := make(chan int, 1)
	stderr := &syncBuffer{}
	go func() { exited <- run([]string{"-config", path}, &strings.Builder{}, stderr) }()
	waitFor(t, "decree-go to listen", func() bool {
		resp, err := http.Get("http://" + addr + "/nope")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusNotFound
	})
	waitFor(t, "the credit watch", func() bool { return sock.Watchers() == 1 })

	status := make(chan int, 1)
	go func() {
		r, _ := http.NewRequest("POST", "http://"+addr+"/notify/backup", strings.NewReader("disk 3 is full"))
		r.Header.Set("Authorization", "Bearer "+strings.Repeat("a", 64))
		resp, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Errorf("in-flight request: %v", err)
			status <- 0
			return
		}
		resp.Body.Close()
		status <- resp.StatusCode
	}()
	waitFor(t, "the emit to reach decree", func() bool { return len(sock.Requests("emit")) == 1 })
	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}

	if got := <-status; got != http.StatusAccepted {
		t.Errorf("in-flight request: status %d, want 202", got)
	}
	select {
	case code := <-exited:
		if code != 0 {
			t.Errorf("exit %d, want 0; stderr %q", code, stderr.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("decree-go did not exit after SIGTERM")
	}
	if _, err := net.DialTimeout("tcp", addr, 100*time.Millisecond); err == nil {
		t.Error("still accepting connections after exit")
	}

	logs := stderr.String()
	for _, want := range []string{`"msg":"route"`, `"route":"/notify/{title}"`, `"msg":"request"`, `"status":202`, `"msg":"connected to decree's socket"`} {
		if !strings.Contains(logs, want) {
			t.Errorf("stderr lacks %s:\n%s", want, logs)
		}
	}
	for _, leak := range []string{strings.Repeat("a", 64), "disk 3 is full", "/notify/backup"} {
		if strings.Contains(logs, leak) {
			t.Errorf("stderr contains %q:\n%s", leak, logs)
		}
	}
	// No decree process ran for the request: only validation's.
	for _, c := range stub.Calls(t) {
		if !strings.HasSuffix(c, " --version") && !strings.HasSuffix(c, " check --format json") && !strings.Contains(c, " daemon ") {
			t.Errorf("decree ran: %s", c)
		}
	}
}

// TestAcceptanceOpenAPIEnv: with DECREE_GO_OPENAPI unset, false or
// true, decree-go starts and GET /openapi.json is a 404, a 404 or a
// 200; with any other value it does not start.
func TestAcceptanceOpenAPIEnv(t *testing.T) {
	for _, c := range []struct {
		name  string
		value string // "-" unsets it
		want  int    // 0: a startup error
	}{
		{"unset", "-", http.StatusNotFound},
		{"false", "false", http.StatusNotFound},
		{"true", "true", http.StatusOK},
		{"maybe", "maybe", 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			path, _ := exampleProject(t)
			addr := freeAddr(t)
			t.Setenv("DECREE_GO_LISTEN", addr)
			t.Setenv(config.OpenAPIEnv, c.value)
			if c.value == "-" {
				os.Unsetenv(config.OpenAPIEnv)
			}
			if c.want == 0 {
				code, errOut := runRefused(t, "-config", path)
				if code != 1 || !strings.Contains(errOut, config.OpenAPIEnv+` is "maybe"; it must be true or false`) {
					t.Errorf("exit %d, stderr %q; want 1 naming %s", code, errOut, config.OpenAPIEnv)
				}
				return
			}

			exited := make(chan int, 1)
			var stderr strings.Builder
			go func() { exited <- run([]string{"-config", path}, &strings.Builder{}, &stderr) }()
			var status int
			waitFor(t, "decree-go to listen", func() bool {
				resp, err := http.Get("http://" + addr + "/openapi.json")
				if err != nil {
					return false
				}
				resp.Body.Close()
				status = resp.StatusCode
				return true
			})
			if status != c.want {
				t.Errorf("GET /openapi.json: %d, want %d", status, c.want)
			}
			if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			select {
			case code := <-exited:
				if code != 0 {
					t.Errorf("exit %d, want 0; stderr %q", code, stderr.String())
				}
			case <-time.After(10 * time.Second):
				t.Fatal("decree-go did not exit after SIGTERM")
			}
		})
	}
}

// TestAcceptanceOldListenEnvIgnored: with the old name's LISTEN variable set and
// DECREE_GO_LISTEN unset, decree-go starts on its default address, not
// the old variable's (order 11). Should another process hold the default
// port, the bind error still names the default address.
func TestAcceptanceOldListenEnvIgnored(t *testing.T) {
	path, _ := exampleProject(t)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var kept []string
	for _, line := range strings.Split(string(data), "\n") {
		if !strings.HasPrefix(line, "listen:") {
			kept = append(kept, line)
		}
	}
	write(t, path, strings.Join(kept, "\n"))
	old := freeAddr(t)
	t.Setenv("DECREE_GO"+"_REST_LISTEN", old)

	stderr := &syncBuffer{}
	exited := make(chan int, 1)
	go func() { exited <- run([]string{"-config", path}, &strings.Builder{}, stderr) }()
	code, running := -1, false
	waitFor(t, "decree-go to listen or exit", func() bool {
		select {
		case code = <-exited:
			return true
		default:
		}
		running = strings.Contains(stderr.String(), `"msg":"listening"`)
		return running
	})
	if _, err := net.DialTimeout("tcp", old, 100*time.Millisecond); err == nil {
		t.Errorf("listening on %s, the old variable's address", old)
	}
	if running {
		if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		select {
		case code = <-exited:
		case <-time.After(10 * time.Second):
			t.Fatal("decree-go did not exit after SIGTERM")
		}
	}
	logs := stderr.String()
	if running && code != 0 {
		t.Errorf("exit %d, want 0; stderr %q", code, logs)
	}
	if !strings.Contains(logs, config.DefaultListen) || strings.Contains(logs, old) {
		t.Errorf("stderr should name %s and not %s:\n%s", config.DefaultListen, old, logs)
	}
}

// TestAcceptanceNoDaemon is the acceptance criterion: with no daemon
// serving the socket, an emit is a 503 with Retry-After, a read endpoint
// serves its file, and /healthz after the grace period is unhealthy,
// naming the socket.
func TestAcceptanceNoDaemon(t *testing.T) {
	path, stub := exampleProject(t)
	t.Setenv(config.DaemonEnv, "false")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	write(t, path, strings.Replace(string(data), "interval: 2s", "interval: 2s\n  grace: 1s", 1))
	const id = "20261206T000000Z-abcdef"
	lease := filepath.Join(config.StateDir(filepath.Dir(path), "gpu_lease"), "status", "leases", id+".json")
	write(t, lease, `{"held":true}`)
	addr := freeAddr(t)
	t.Setenv("DECREE_GO_LISTEN", addr)

	exited := make(chan int, 1)
	stderr := &syncBuffer{}
	go func() { exited <- run([]string{"-config", path}, &strings.Builder{}, stderr) }()
	defer func() {
		syscall.Kill(os.Getpid(), syscall.SIGTERM)
		select {
		case <-exited:
		case <-time.After(10 * time.Second):
			t.Error("decree-go did not exit after SIGTERM")
		}
	}()
	get := func(method, p, bearer, body string) *http.Response {
		r, _ := http.NewRequest(method, "http://"+addr+p, strings.NewReader(body))
		if bearer != "" {
			r.Header.Set("Authorization", "Bearer "+bearer)
		}
		resp, err := http.DefaultClient.Do(r)
		if err != nil {
			return nil
		}
		return resp
	}
	waitFor(t, "decree-go to listen", func() bool {
		resp := get("GET", "/healthz", "", "")
		if resp != nil {
			resp.Body.Close()
		}
		return resp != nil
	})

	resp := get("POST", "/notify/backup", strings.Repeat("a", 64), "x")
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" {
		t.Errorf("emit: %d, Retry-After %q; want 503 with Retry-After", resp.StatusCode, resp.Header.Get("Retry-After"))
	}

	resp = get("GET", "/leases/by-id/"+id, strings.Repeat("r", 40), "")
	got, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(got) != `{"held":true}` {
		t.Errorf("read: %d %s, want 200 with the file", resp.StatusCode, got)
	}

	time.Sleep(1100 * time.Millisecond)
	resp = get("GET", "/healthz", "", "")
	var health struct {
		OK     bool `json:"ok"`
		Socket struct {
			Path      string `json:"path"`
			Connected bool   `json:"connected"`
		} `json:"socket"`
	}
	json.NewDecoder(resp.Body).Decode(&health)
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || health.OK || health.Socket.Connected || health.Socket.Path != ".decree/daemon.sock" {
		t.Errorf("/healthz after the grace period: %d %+v; want 503 naming .decree/daemon.sock, not connected", resp.StatusCode, health)
	}
	if code := runHealthcheckCode(t, path); code != 1 {
		t.Errorf("-healthcheck exit %d, want 1", code)
	}
	if calls := stub.Calls(t); len(calls) != 2 {
		t.Errorf("decree calls %q, want only validation's", calls)
	}
}

func runHealthcheckCode(t *testing.T, path string) int {
	t.Helper()
	return run([]string{"-healthcheck", "-config", path}, &strings.Builder{}, &strings.Builder{})
}
