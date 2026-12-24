package server

import (
	"net/http"
	"time"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/decreesock"
)

// HealthRoute is the path of the health endpoint (SPEC.md §7), served
// whatever the config.
const HealthRoute = config.HealthPath

// DaemonState is the supervised daemon's state, as /healthz reports it.
type DaemonState struct {
	Running bool
	// PID is the daemon's process id while it runs, otherwise 0.
	PID      int
	Restarts int
	// Since is when the daemon last started or stopped; zero before it
	// first started.
	Since time.Time
	// GaveUp is why the daemon is not restarted; "" while it is supervised.
	GaveUp string
}

// health is the body of /healthz.
type health struct {
	OK     bool         `json:"ok"`
	Daemon daemonHealth `json:"daemon"`
	Socket socketHealth `json:"socket"`
	// NATS is the NATS connection, present when the config has a nats:
	// block.
	NATS   *natsHealth  `json:"nats,omitempty"`
	Config configHealth `json:"config"`
}

// natsHealth is the connection the NATS endpoints fetch through.
type natsHealth struct {
	Connected bool       `json:"connected"`
	Since     *time.Time `json:"since"`
}

// socketHealth is the connection to decree's socket, which every emit and
// reply goes through.
type socketHealth struct {
	// Path is the socket, relative to the project.
	Path      string `json:"path"`
	Connected bool   `json:"connected"`
	// Ready is whether it is connected and its credits.watch succeeded,
	// so the credit gate holds decree's counts.
	Ready bool `json:"ready"`
	// Since is when it connected or was lost; null before it first
	// connected.
	Since *time.Time `json:"since"`
	// Grace is whether the start-up grace period still lasts, during
	// which not being connected is healthy.
	Grace bool `json:"grace"`
}

// SocketPath is the socket as /healthz names it, relative to the project.
const SocketPath = ".decree/" + decreesock.Name

type daemonHealth struct {
	Enabled  bool       `json:"enabled"`
	Running  bool       `json:"running"`
	PID      *int       `json:"pid"`
	Restarts int        `json:"restarts"`
	Since    *time.Time `json:"since"`
	// Error is why the daemon is not restarted; absent while it is
	// supervised.
	Error string `json:"error,omitempty"`
}

type configHealth struct {
	LoadedAt time.Time `json:"loaded_at"`
	Error    *string   `json:"error"`
}

// serveHealth is GET /healthz: no authentication, and exempt from the
// rate budgets. It is 503 when the daemon is enabled but not running,
// decree's socket is not connected after the start-up grace period, or
// the last config reload failed.
func (s *Server) serveHealth(w http.ResponseWriter, r *http.Request) {
	logged(r).route = HealthRoute
	if s.health == nil {
		s.notFound(w, r)
		return
	}
	h := s.health()
	status := http.StatusOK
	if !h.OK {
		status = http.StatusServiceUnavailable
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, status, h)
}

// health reports the daemon, decree's socket and the config. The daemon is the one of the
// startup config: daemon.* takes effect only on restart.
func (l *Live) health() health {
	var h health
	h.Daemon.Enabled = l.boot.Daemon.Enabled
	if h.Daemon.Enabled && l.Daemon != nil {
		st := l.Daemon()
		h.Daemon.Running = st.Running
		h.Daemon.Restarts = st.Restarts
		h.Daemon.Error = st.GaveUp
		if st.Running {
			pid := st.PID
			h.Daemon.PID = &pid
		}
		if !st.Since.IsZero() {
			since := st.Since.UTC()
			h.Daemon.Since = &since
		}
	}
	h.Socket.Path = SocketPath
	if sock := l.Server().opts.Socket; sock != nil {
		connected, since := sock.State()
		h.Socket.Connected = connected
		h.Socket.Ready = connected && sock.Ready()
		if !since.IsZero() {
			s := since.UTC()
			h.Socket.Since = &s
		}
	}
	h.Socket.Grace = time.Since(l.started) < l.boot.Daemon.Grace.Std()
	natsOK := true
	if l.NATS != nil {
		connected, since := l.NATS()
		h.NATS = &natsHealth{Connected: connected}
		if !since.IsZero() {
			s := since.UTC()
			h.NATS.Since = &s
		}
		natsOK = connected || h.Socket.Grace
	}
	loadedAt, err := l.ConfigState()
	h.Config.LoadedAt = loadedAt.UTC()
	if err != nil {
		msg := err.Error()
		h.Config.Error = &msg
	}
	h.OK = (!h.Daemon.Enabled || h.Daemon.Running) && (h.Socket.Ready || h.Socket.Grace) && natsOK && err == nil
	return h
}
