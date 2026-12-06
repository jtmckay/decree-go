//go:build unix

package main

import (
	"net"
	"net/http"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jtmckay/decree-go/internal/config"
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

// TestServeUntilSIGTERM runs decree-go on the example config: it listens
// on DECREE_GO_LISTEN, runs decree under umask 027, and on SIGTERM
// finishes the in-flight request before it exits 0.
func TestServeUntilSIGTERM(t *testing.T) {
	old := syscall.Umask(0o022)
	defer syscall.Umask(old)

	path, stub := exampleProject(t)
	stub.SetEmitSleep(t, "1")
	addr := freeAddr(t)
	t.Setenv("DECREE_GO_LISTEN", addr)

	exited := make(chan int, 1)
	var stderr strings.Builder
	go func() { exited <- run([]string{"-config", path}, &strings.Builder{}, &stderr) }()
	waitFor(t, "decree-go to listen", func() bool {
		resp, err := http.Get("http://" + addr + "/nope")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusNotFound
	})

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
	waitFor(t, "decree emit to start", func() bool { return len(stub.Emits(t)) == 1 })
	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}

	if got := <-status; got != http.StatusCreated {
		t.Errorf("in-flight request: status %d, want 201", got)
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
	for _, want := range []string{`"msg":"route"`, `"route":"/notify/{title}"`, `"msg":"request"`, `"status":201`} {
		if !strings.Contains(logs, want) {
			t.Errorf("stderr lacks %s:\n%s", want, logs)
		}
	}
	for _, leak := range []string{strings.Repeat("a", 64), "disk 3 is full", "/notify/backup"} {
		if strings.Contains(logs, leak) {
			t.Errorf("stderr contains %q:\n%s", leak, logs)
		}
	}

	e := stub.Emits(t)[0]
	if e.Umask != "0027" {
		t.Errorf("decree's umask %q, want 0027", e.Umask)
	}
	st, err := os.Stat(e.StdinFile)
	if err != nil {
		t.Fatal(err)
	}
	if mode := st.Mode().Perm(); mode != 0o640 {
		t.Errorf("a file decree creates has mode %#o, want 0640", mode)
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
