package decreesock

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/jtmckay/decree-go/internal/decreetest"
)

// start runs a client of the stub socket in dir, watching machines, and
// waits until it holds a count for each.
func start(t *testing.T, sock *decreetest.Socket, machines ...string) *Client {
	t.Helper()
	c := New(sock.Path)
	c.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	c.Watch(machines)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); c.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	for _, m := range machines {
		waitFor(t, "a count for "+m, func() bool { _, _, ok := c.Available(m); return ok })
	}
	return c
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func emit(c *Client, machine string) (EmitResult, error) {
	return c.Emit(context.Background(), EmitParams{Machine: machine, Body: "x\n"})
}

func TestEmitAndCredits(t *testing.T) {
	sock := decreetest.ServeSocket(t, t.TempDir(), "notify", "bounded")
	sock.SetQueue("bounded", 2)
	c := start(t, sock, "notify", "bounded")

	if n, bounded, _ := c.Available("bounded"); n != 2 || !bounded {
		t.Fatalf("bounded: %d, %v; want 2 credits", n, bounded)
	}
	if n, bounded, _ := c.Available("notify"); n != DefaultMaxInFlight || bounded {
		t.Fatalf("notify: %d, %v; want unbounded, %d in flight left", n, bounded, DefaultMaxInFlight)
	}
	for i := 0; i < 2; i++ {
		if res, err := emit(c, "bounded"); err != nil || res.ID == "" {
			t.Fatalf("emit %d: %v, %v", i, res, err)
		}
	}
	// Both are queued: the gate is at 0 once decree's notification counts
	// them, and refuses without asking decree.
	waitFor(t, "0 credits", func() bool { n, _, _ := c.Available("bounded"); return n == 0 })
	if _, err := emit(c, "bounded"); !errors.Is(err, ErrNoCredits) {
		t.Fatalf("emit at 0 credits: %v, want ErrNoCredits", err)
	}
	if got := len(sock.Requests("emit")); got != 2 {
		t.Errorf("decree got %d emits, want 2", got)
	}
	// A claim raises the credits, and the gate opens.
	sock.Claim("bounded")
	waitFor(t, "1 credit", func() bool { n, _, _ := c.Available("bounded"); return n == 1 })
	if _, err := emit(c, "bounded"); err != nil {
		t.Fatalf("emit after a claim: %v", err)
	}
}

func TestQueueFullZeroesTheCount(t *testing.T) {
	sock := decreetest.ServeSocket(t, t.TempDir(), "m")
	sock.SetQueue("m", 5)
	c := start(t, sock, "m")
	sock.Fail("emit", &decreetest.RPCError{Code: CodeQueueFull, Message: "Queue full", Data: map[string]any{"machine": "m", "queue": 5}})
	_, err := emit(c, "m")
	if !IsCode(err, CodeQueueFull) {
		t.Fatalf("emit: %v, want -32001", err)
	}
	if n, _, _ := c.Available("m"); n != 0 {
		t.Errorf("%d credits after -32001, want 0", n)
	}
}

func TestFailuresReturnTheCredit(t *testing.T) {
	for _, c := range []struct {
		name  string
		setup func(*decreetest.Socket, *Client)
		check func(error) bool
	}{
		{"invalid params", func(s *decreetest.Socket, _ *Client) {
			s.Fail("emit", &decreetest.RPCError{Code: CodeInvalidParams, Message: "Invalid params", Data: "param `rounds` must be of type `int`"})
		}, func(err error) bool {
			var re *RPCError
			return errors.As(err, &re) && re.Code == CodeInvalidParams && re.Text() == "param `rounds` must be of type `int`"
		}},
		{"internal", func(s *decreetest.Socket, _ *Client) {
			s.Fail("emit", &decreetest.RPCError{Code: CodeInternal, Message: "Internal error", Data: "disk full"})
		}, func(err error) bool { return IsCode(err, CodeInternal) }},
		{"timeout", func(s *decreetest.Socket, cl *Client) {
			s.SetDelay("emit", 300*time.Millisecond)
			cl.CallTimeout = 50 * time.Millisecond
		}, func(err error) bool { return errors.Is(err, ErrTimeout) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			sock := decreetest.ServeSocket(t, t.TempDir(), "m")
			sock.SetQueue("m", 1)
			cl := start(t, sock, "m")
			c.setup(sock, cl)
			if _, err := emit(cl, "m"); !c.check(err) {
				t.Fatalf("emit: %v", err)
			}
			if n, _, _ := cl.Available("m"); n != 1 {
				t.Errorf("%d credits, want the 1 taken returned", n)
			}
		})
	}
}

func TestDuplicateReturnsTheCredit(t *testing.T) {
	sock := decreetest.ServeSocket(t, t.TempDir(), "m")
	sock.SetQueue("m", 3)
	c := start(t, sock, "m")
	p := EmitParams{Machine: "m", Body: "x\n", IdempotencyKey: "k1"}
	first, err := c.Emit(context.Background(), p)
	if err != nil || first.Duplicate {
		t.Fatal(first, err)
	}
	waitFor(t, "2 credits", func() bool { n, _, _ := c.Available("m"); return n == 2 })
	second, err := c.Emit(context.Background(), p)
	if err != nil || !second.Duplicate || second.ID != first.ID {
		t.Fatalf("second: %+v, %v; want a duplicate of %s", second, err, first.ID)
	}
	if n, _, _ := c.Available("m"); n != 2 {
		t.Errorf("%d credits after a duplicate, want 2", n)
	}
	if q := sock.Queued("m"); q != 1 {
		t.Errorf("%d queued, want 1", q)
	}
}

func TestNullCreditsBoundedByMaxInFlight(t *testing.T) {
	sock := decreetest.ServeSocket(t, t.TempDir(), "m")
	c := start(t, sock, "m")
	c.SetMaxInFlight(1)
	sock.SetDelay("emit", 300*time.Millisecond)
	errc := make(chan error, 1)
	go func() { _, err := emit(c, "m"); errc <- err }()
	waitFor(t, "one emit in flight", func() bool { n, _, _ := c.Available("m"); return n == 0 })
	if _, err := emit(c, "m"); !errors.Is(err, ErrNoCredits) {
		t.Fatalf("second emit: %v, want ErrNoCredits", err)
	}
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	if n, bounded, _ := c.Available("m"); n != 1 || bounded {
		t.Errorf("after the emit: %d, %v; want 1 in flight left", n, bounded)
	}
}

func TestNotConnected(t *testing.T) {
	dir := t.TempDir()
	c := New(Path(dir))
	c.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	if _, err := emit(c, "m"); !errors.Is(err, ErrNotConnected) {
		t.Errorf("emit: %v, want ErrNotConnected", err)
	}
	if _, err := c.Reply(context.Background(), ReplyParams{To: "w", Event: "e"}); !errors.Is(err, ErrNotConnected) {
		t.Errorf("reply: %v, want ErrNotConnected", err)
	}
	if ok, _ := c.State(); ok {
		t.Error("connected before Run")
	}
}

func TestReconnectRenewsTheWatch(t *testing.T) {
	sock := decreetest.ServeSocket(t, t.TempDir(), "m", "n")
	sock.SetQueue("m", 4)
	c := start(t, sock, "m")
	sock.Close()
	waitFor(t, "disconnected", func() bool { ok, _ := c.State(); return !ok })
	if _, err := emit(c, "m"); !errors.Is(err, ErrNotConnected) {
		t.Fatalf("emit while down: %v", err)
	}
	// A new machine to watch, set while down, is watched on reconnect.
	c.Watch([]string{"m", "n"})
	sock.Restart(t)
	waitFor(t, "reconnected with both counts", func() bool {
		_, _, okm := c.Available("m")
		_, _, okn := c.Available("n")
		return okm && okn
	})
	watches := sock.Requests("credits.watch")
	if len(watches) != 2 {
		t.Fatalf("%d credits.watch, want 2", len(watches))
	}
	var p struct{ Machines []string }
	watches[1].Decode(t, &p)
	if len(p.Machines) != 2 || p.Machines[0] != "m" || p.Machines[1] != "n" {
		t.Errorf("renewed watch %v, want [m n]", p.Machines)
	}
}

func TestWatchFallsBackToEveryMachine(t *testing.T) {
	sock := decreetest.ServeSocket(t, t.TempDir(), "m")
	c := New(sock.Path)
	c.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	c.Watch([]string{"m", "gone"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.Run(ctx)
	waitFor(t, "a count for m", func() bool { _, _, ok := c.Available("m"); return ok })
	if _, _, ok := c.Available("gone"); ok {
		t.Error("a count for a machine decree does not know")
	}
}

func TestNotificationRemovesAMachine(t *testing.T) {
	sock := decreetest.ServeSocket(t, t.TempDir(), "m")
	c := start(t, sock, "m")
	sock.SendCredits(map[string]*int64{}, "m")
	waitFor(t, "m removed", func() bool { _, _, ok := c.Available("m"); return !ok })
	if _, err := emit(c, "m"); !errors.Is(err, ErrNoCredits) {
		t.Errorf("emit to a removed machine: %v, want ErrNoCredits", err)
	}
}

// TestFailedWatchIsRetried: a credits.watch answered -32603 on a live
// connection is sent again, with backoff, without reconnecting. Until it
// succeeds the client is not Ready and the gate refuses every emit.
func TestFailedWatchIsRetried(t *testing.T) {
	sock := decreetest.ServeSocket(t, t.TempDir(), "m")
	sock.FailNext("credits.watch", &decreetest.RPCError{Code: CodeInternal, Message: "Internal error"}, 2)
	c := New(sock.Path)
	c.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	c.Watch([]string{"m"})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); c.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })

	waitFor(t, "the first watch", func() bool { return len(sock.Requests("credits.watch")) >= 1 })
	waitFor(t, "a connection", func() bool { connected, _ := c.State(); return connected })
	_, connectedAt := c.State()
	if c.Ready() {
		t.Error("ready after a failed watch")
	}
	if _, err := emit(c, "m"); !errors.Is(err, ErrNoCredits) {
		t.Errorf("emit before the watch succeeded: %v, want ErrNoCredits", err)
	}
	waitFor(t, "ready", c.Ready)
	if got := len(sock.Requests("credits.watch")); got != 3 {
		t.Errorf("credits.watch sent %d times, want 3", got)
	}
	if _, err := emit(c, "m"); err != nil {
		t.Errorf("emit after the watch succeeded: %v", err)
	}
	if connected, since := c.State(); !connected || !since.Equal(connectedAt) {
		t.Error("the client reconnected")
	}
}

// TestTakeCredits: credits taken at once are bounded by the count, each
// emits once, and an unused one returns.
func TestTakeCredits(t *testing.T) {
	sock := decreetest.ServeSocket(t, t.TempDir(), "m")
	sock.SetQueue("m", 3)
	c := start(t, sock, "m")

	credits, err := c.TakeCredits("m", 5)
	if err != nil || len(credits) != 3 {
		t.Fatalf("TakeCredits(5) = %d, %v; want 3", len(credits), err)
	}
	if _, err := c.TakeCredits("m", 1); !errors.Is(err, ErrNoCredits) {
		t.Fatalf("a fourth credit: %v, want ErrNoCredits", err)
	}
	if _, err := emit(c, "m"); !errors.Is(err, ErrNoCredits) {
		t.Fatalf("an emit with every credit taken: %v, want ErrNoCredits", err)
	}
	if _, err := credits[0].Emit(context.Background(), EmitParams{Machine: "m", Body: "x\n"}); err != nil {
		t.Fatal(err)
	}
	if _, err := credits[0].Emit(context.Background(), EmitParams{Machine: "m", Body: "x\n"}); err == nil {
		t.Error("a credit emitted twice")
	}
	if _, err := credits[1].Emit(context.Background(), EmitParams{Machine: "other", Body: "x\n"}); err == nil {
		t.Error("a credit of m emitted for another machine")
	}
	credits[2].Return()
	credits[2].Return()
	// One queued; two returned: 2 left once decree's notification counts it.
	waitFor(t, "2 credits", func() bool { n, _, _ := c.Available("m"); return n == 2 })
	if got := len(sock.Requests("emit")); got != 1 {
		t.Errorf("decree got %d emits, want 1", got)
	}
}

// TestChangedSignals: a credits notification closes Changed.
func TestChangedSignals(t *testing.T) {
	sock := decreetest.ServeSocket(t, t.TempDir(), "m")
	sock.SetQueue("m", 1)
	c := start(t, sock, "m")
	ch := c.Changed()
	sock.SetQueue("m", 4)
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("Changed not closed by a notification")
	}
}
