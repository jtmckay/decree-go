//go:build unix

package main

import (
	"encoding/json"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats.go/micro"

	"github.com/jtmckay/decree-go/internal/natstest"
)

// TestAcceptanceCheckStatusErrors is the fifth acceptance criterion of
// 15: a status endpoint with a body key, a NATS read endpoint with a
// stream, and a NATS status endpoint with a wildcard subject fail -check,
// which names each error.
func TestAcceptanceCheckStatusErrors(t *testing.T) {
	path := natsProject(t, `daemon: { enabled: false }
nats: { url: nats://127.0.0.1:4222 }
endpoints:
  - path: /runs/{id}
    action: status
    secret_env: STATUS_SECRET
    body: none
    status: { run: "{{id}}" }
  - nats: { stream: STATE, subject: decree.read.leases }
    action: read
    read: { machine: notify, path: status/leases }
  - nats: { subject: decree.runs.* }
    action: status
`)
	t.Setenv("STATUS_SECRET", strings.Repeat("s", 40))
	code, out, errOut := runCLI("-check", "-config", path)
	if code != 1 {
		t.Fatalf("exit %d, want 1; stdout %q", code, out)
	}
	for _, want := range []string{
		"config invalid: 3 error(s)",
		"endpoint /runs/{id}: config: body is not allowed with action: status",
		"endpoint nats:STATE/: nats: nats.stream and nats.consumer are not allowed with action: read",
		"endpoint nats:decree.runs.*: nats: nats.subject holds a wildcard",
	} {
		if !strings.Contains(errOut, want) {
			t.Errorf("stderr lacks %q:\n%s", want, errOut)
		}
	}
}

// TestAcceptanceServeServiceInfo is the fourth acceptance criterion of 15,
// end to end: decree-go with a NATS status and a NATS read endpoint
// answers $SRV.INFO.decree-go with one service endpoint for each, and a
// status request with the stub decree's answer.
func TestAcceptanceServeServiceInfo(t *testing.T) {
	ns := natstest.Run(t)
	nc, _ := ns.Connect(t)
	addr := freeAddr(t)
	path := natsProject(t, `listen: `+addr+`
daemon: { enabled: false }
nats: { url: `+ns.URL+` }
endpoints:
  - nats: { subject: decree.runs.get }
    action: status
  - nats: { subject: decree.read.leases }
    action: read
    read: { machine: notify, path: status/leases }
`)
	exited := make(chan int, 1)
	stderr := &syncBuffer{}
	go func() { exited <- run([]string{"-config", path}, &strings.Builder{}, stderr) }()
	defer func() {
		if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		select {
		case code := <-exited:
			if code != 0 {
				t.Errorf("exit %d, want 0; stderr %s", code, stderr)
			}
		case <-time.After(20 * time.Second):
			t.Fatal("decree-go did not exit after SIGTERM")
		}
	}()

	var info micro.Info
	waitFor(t, "$SRV.INFO.decree-go", func() bool {
		m, err := nc.Request("$SRV.INFO.decree-go", nil, 200*time.Millisecond)
		return err == nil && json.Unmarshal(m.Data, &info) == nil
	})
	subjects := map[string]string{}
	for _, ep := range info.Endpoints {
		subjects[ep.Subject] = ep.Metadata["action"]
	}
	if len(info.Endpoints) != 2 || subjects["decree.runs.get"] != "status" || subjects["decree.read.leases"] != "read" {
		t.Errorf("service endpoints %+v, want one for each NATS endpoint", info.Endpoints)
	}

	m, err := nc.Request("decree.runs.get", []byte(`{"id": "20991205T060511.812166Z-aaaaaa"}`), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if code := m.Header.Get(micro.ErrorCodeHeader); code != "404" {
		t.Errorf("unknown run: code %q, want 404", code)
	}
}
