// Package natsingress is decree-go's NATS front door (SPEC.md §15): each
// NATS endpoint is a durable JetStream pull consumer whose messages are
// emitted, or replied, through decree's socket. A message is fetched only
// when the machine's credit gate has room for it, and acked only once
// decree owns it.
package natsingress

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"

	"github.com/jtmckay/decree-go/internal/config"
)

// DefaultName is the connection's name when nats.name is not set.
const DefaultName = "decree-go"

// connState tracks the NATS connection for /healthz.
type connState struct {
	mu        sync.Mutex
	connected bool
	since     time.Time
}

func (s *connState) set(connected bool) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.connected, s.since = connected, time.Now()
	s.mu.Unlock()
}

// options are the nats.Connect options of the nats: block, with suffix
// appended to the connection's name. Credentials come only from the
// environment. st may be nil.
func options(c *config.Config, logger *slog.Logger, st *connState, suffix string) ([]nats.Option, error) {
	n := c.NATS
	name := n.Name
	if name == "" {
		name = DefaultName
	}
	name += suffix
	url := config.RedactURL(n.URL)
	opts := []nats.Option{
		nats.Name(name),
		// The server may come up after decree-go: keep trying, and keep
		// reconnecting, for as long as decree-go runs.
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(-1),
		nats.ConnectHandler(func(*nats.Conn) {
			st.set(true)
			logger.Info("connected to NATS", "url", url)
		}),
		nats.ReconnectHandler(func(*nats.Conn) {
			st.set(true)
			logger.Info("reconnected to NATS", "url", url)
		}),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			st.set(false)
			attrs := []any{"url", url}
			if err != nil {
				attrs = append(attrs, "error", err.Error())
			}
			logger.Warn("lost the connection to NATS; reconnecting", attrs...)
		}),
		nats.ClosedHandler(func(*nats.Conn) { st.set(false) }),
	}
	if n.CredsEnv != "" {
		creds := []byte(os.Getenv(n.CredsEnv))
		jwt, err := nkeys.ParseDecoratedJWT(creds)
		if err != nil {
			return nil, fmt.Errorf("nats.creds_env %s: %w", n.CredsEnv, err)
		}
		kp, err := nkeys.ParseDecoratedUserNKey(creds)
		if err != nil {
			return nil, fmt.Errorf("nats.creds_env %s: %w", n.CredsEnv, err)
		}
		opts = append(opts, nats.UserJWT(
			func() (string, error) { return jwt, nil },
			func(nonce []byte) ([]byte, error) { return kp.Sign(nonce) },
		))
	}
	if n.NkeyEnv != "" {
		kp, err := nkeys.FromSeed([]byte(os.Getenv(n.NkeyEnv)))
		if err != nil {
			return nil, fmt.Errorf("nats.nkey_env %s: %w", n.NkeyEnv, err)
		}
		pub, err := kp.PublicKey()
		if err != nil {
			return nil, fmt.Errorf("nats.nkey_env %s: %w", n.NkeyEnv, err)
		}
		opts = append(opts, nats.Nkey(pub, kp.Sign))
	}
	if ca := c.NATSTLSCA(); ca != "" {
		opts = append(opts, nats.RootCAs(ca))
	}
	return opts, nil
}

// connect opens the one NATS connection of the nats: block. A server that
// is not up yet is not an error: the connection keeps trying.
func connect(c *config.Config, logger *slog.Logger, st *connState) (*nats.Conn, error) {
	if c.NATS == nil {
		return nil, errors.New("no nats: block")
	}
	opts, err := options(c, logger, st, "")
	if err != nil {
		return nil, err
	}
	nc, err := nats.Connect(c.NATS.URL, opts...)
	if err != nil {
		return nil, fmt.Errorf("connect to NATS at %s: %w", config.RedactURL(c.NATS.URL), err)
	}
	if nc.IsConnected() {
		st.set(true) // ConnectHandler logs it
	}
	return nc, nil
}

// Connect opens another connection as the nats: block of c says, its
// name nats.name (or decree-go) followed by suffix, for a part of
// decree-go that must not share the ingress's connection. A server that
// is not up yet is not an error: the connection keeps trying.
func Connect(c *config.Config, logger *slog.Logger, suffix string) (*nats.Conn, error) {
	if c.NATS == nil {
		return nil, errors.New("no nats: block")
	}
	opts, err := options(c, logger, nil, suffix)
	if err != nil {
		return nil, err
	}
	nc, err := nats.Connect(c.NATS.URL, opts...)
	if err != nil {
		return nil, fmt.Errorf("connect to NATS at %s: %w", config.RedactURL(c.NATS.URL), err)
	}
	return nc, nil
}
