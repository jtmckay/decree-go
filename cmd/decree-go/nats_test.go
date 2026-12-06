//go:build unix

package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/decreetest"
	"github.com/jtmckay/decree-go/internal/natstest"
)

// natsProject is a project whose config has only NATS endpoints, with
// the daemon left to its own container.
func natsProject(t *testing.T, body string) string {
	t.Helper()
	proj := t.TempDir()
	write(t, config.MachineFile(proj, "notify"), notifyMachine)
	path := filepath.Join(proj, ".decree", "decree-go.yml")
	write(t, path, body)
	stub := decreetest.New(t)
	stub.OnPath(t)
	t.Setenv("DECREE_GO_SECRET", "")
	os.Unsetenv("DECREE_GO_SECRET")
	t.Setenv(config.OpenAPIEnv, "")
	t.Setenv(config.DaemonEnv, "")
	return path
}

// TestAcceptanceCheckNATSErrors: a param from a subject token without a
// pattern, and a NATS reply endpoint with a wildcard subject, fail
// -check, which names each error.
func TestAcceptanceCheckNATSErrors(t *testing.T) {
	path := natsProject(t, `daemon: { enabled: false }
nats: { url: nats://127.0.0.1:4222 }
endpoints:
  - nats: { stream: ORDERS, consumer: decree-orders, subject: orders.*.created }
    message:
      machine: notify
      params:
        title: { from: subject_token, index: 1 }
  - nats: { stream: REPLIES, consumer: decree-replies, subject: decree.reply.* }
    action: reply
`)
	code, out, errOut := runCLI("-check", "-config", path)
	if code != 1 {
		t.Fatalf("exit %d, want 1; stdout %q", code, out)
	}
	for _, want := range []string{
		"config invalid: 2 error(s)",
		"endpoint nats:ORDERS/decree-orders: nats: params.title: a param from a subject token must declare a pattern",
		"endpoint nats:REPLIES/decree-replies: nats: nats.subject holds a wildcard",
	} {
		if !strings.Contains(errOut, want) {
			t.Errorf("stderr lacks %q:\n%s", want, errOut)
		}
	}
}

// TestAcceptanceSIGTERMWithEmitsInFlight: with 3 emits in flight,
// SIGTERM stops fetching, the emits that got an id are acked, and
// decree-go exits 0. The other messages stay in the stream.
func TestAcceptanceSIGTERMWithEmitsInFlight(t *testing.T) {
	ns := natstest.Run(t)
	_, js := ns.Connect(t)
	natstest.Stream(t, js, "ORDERS", "orders.>")
	addr := freeAddr(t)
	path := natsProject(t, `listen: `+addr+`
daemon: { enabled: false }
limits: { max_in_flight: 3 }
nats: { url: `+ns.URL+` }
endpoints:
  - nats: { stream: ORDERS, consumer: decree-orders, subject: orders.new }
    message: { machine: notify }
`)
	sock := decreetest.ServeSocket(t, filepath.Dir(filepath.Dir(path)))
	sock.SetDelay("emit", time.Second)
	for i := 0; i < 5; i++ {
		natstest.Publish(t, js, "orders.new", "order", nil)
	}

	exited := make(chan int, 1)
	stderr := &syncBuffer{}
	go func() { exited <- run([]string{"-config", path}, &strings.Builder{}, stderr) }()
	// The stub answers one request at a time, 1 s each: wait until all
	// three were sent, the first still unanswered.
	waitFor(t, "3 emits in flight", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		c, err := js.Consumer(ctx, "ORDERS", "decree-orders")
		if err != nil {
			return false
		}
		info, err := c.Info(ctx)
		return err == nil && info.NumAckPending == 3
	})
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

	if n := len(sock.Requests("emit")); n != 3 {
		t.Errorf("%d emits, want 3: nothing more fetched", n)
	}
	info := natstest.ConsumerInfo(t, js, "ORDERS", "decree-orders")
	if info.NumAckPending != 0 || info.NumPending != 2 || info.AckFloor.Stream != 3 {
		t.Errorf("consumer: %d awaiting an ack, %d pending, ack floor %d; want 0, 2, 3", info.NumAckPending, info.NumPending, info.AckFloor.Stream)
	}
	if !strings.Contains(stderr.String(), `"msg":"queued"`) {
		t.Errorf("no queued record:\n%s", stderr)
	}
}
