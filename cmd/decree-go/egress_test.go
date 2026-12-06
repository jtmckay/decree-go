//go:build unix

package main

import (
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jtmckay/decree-go/internal/decreetest"
	"github.com/jtmckay/decree-go/internal/natstest"
)

// TestAcceptanceEgressNoStream: with egress configured and no stream
// covering decree.runs.>, decree-go exits non-zero, naming the subject.
func TestAcceptanceEgressNoStream(t *testing.T) {
	ns := natstest.Run(t)
	_, js := ns.Connect(t)
	natstest.Stream(t, js, "ORDERS", "orders.>")
	path := natsProject(t, `listen: `+freeAddr(t)+`
daemon: { enabled: false }
nats:
  url: `+ns.URL+`
  egress: { project: shop }
endpoints:
  - nats: { stream: ORDERS, consumer: decree-orders, subject: orders.new }
    message: { machine: notify }
`)
	decreetest.ServeSocket(t, filepath.Dir(filepath.Dir(path)))
	exited := make(chan int, 1)
	stderr := &syncBuffer{}
	go func() { exited <- run([]string{"-config", path}, &strings.Builder{}, stderr) }()
	select {
	case code := <-exited:
		if code == 0 {
			t.Errorf("exit 0, want non-zero")
		}
	case <-time.After(20 * time.Second):
		t.Fatal("decree-go did not exit")
	}
	if !strings.Contains(stderr.String(), "no JetStream stream covers decree.runs.>") {
		t.Errorf("stderr does not name decree.runs.>:\n%s", stderr)
	}
}

// TestAcceptanceEgressBlockedIsolated: with the egress's NATS connection
// blocked while it publishes, an HTTP emit and a NATS emit are answered
// as usual.
func TestAcceptanceEgressBlockedIsolated(t *testing.T) {
	ns := natstest.Run(t)
	_, js := ns.Connect(t)
	natstest.Stream(t, js, "ORDERS", "orders.>")
	natstest.Stream(t, js, "RUNS", "decree.runs.>")
	proxy := ns.Proxy(t)
	addr := freeAddr(t)
	path := natsProject(t, `listen: `+addr+`
daemon: { enabled: false }
nats:
  url: `+proxy.URL+`
  egress: { project: shop }
endpoints:
  - path: /notify
    body: optional
    message: { machine: notify }
  - nats: { stream: ORDERS, consumer: decree-orders, subject: orders.new }
    message: { machine: notify }
`)
	secret := strings.Repeat("a", 64)
	t.Setenv("DECREE_GO_SECRET", secret)
	sock := decreetest.ServeSocket(t, filepath.Dir(filepath.Dir(path)))

	exited := make(chan int, 1)
	stderr := &syncBuffer{}
	go func() { exited <- run([]string{"-config", path}, &strings.Builder{}, stderr) }()
	waitFor(t, "the egress's subscribe", func() bool { return sock.Subscribers() == 1 })
	if names := strings.Join(proxy.Names(), " "); names != "decree-go decree-go-egress" {
		t.Fatalf("connections %q, want the ingress's and the egress's own", names)
	}

	proxy.Block("decree-go-egress")
	const run = "20261205T060511.812166Z-611573"
	for seq := 1; seq <= 3; seq++ {
		sock.SendEvent("notify", run, decreetest.EventLine(run, "notify", seq, "transition", "2026-12-05T06:05:11.000Z"))
	}
	time.Sleep(200 * time.Millisecond) // the egress is now stuck publishing

	start := time.Now()
	req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/notify", nil)
	req.Header.Set("Authorization", "Bearer "+secret)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Errorf("HTTP emit: %d, want 202", resp.StatusCode)
	}
	natstest.Publish(t, js, "orders.new", "order", nil)
	waitFor(t, "the NATS emit", func() bool { return len(sock.Requests("emit")) == 2 })
	if d := time.Since(start); d > 3*time.Second {
		t.Errorf("the emits took %s with the egress blocked", d)
	}
	if info := natstest.ConsumerInfo(t, js, "ORDERS", "decree-orders"); info.AckFloor.Stream != 1 {
		waitFor(t, "the NATS emit's ack", func() bool {
			return natstest.ConsumerInfo(t, js, "ORDERS", "decree-orders").AckFloor.Stream == 1
		})
	}
	st, err := js.Stream(t.Context(), "RUNS")
	if err != nil {
		t.Fatal(err)
	}
	if info, err := st.Info(t.Context()); err != nil || info.State.Msgs != 0 {
		t.Errorf("RUNS holds %v messages (%v), want 0 while the egress is blocked", info.State.Msgs, err)
	}

	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case code := <-exited:
		if code != 0 {
			t.Errorf("exit %d, want 0; stderr %s", code, stderr)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("decree-go did not exit after SIGTERM")
	}
}
