package server

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/runstatus"
)

// statusFailed is the body of every 500 from a status endpoint; the
// reason is logged, not returned.
const statusFailed = "could not read the run's status"

// serveStatus is SPEC.md §4 steps 6–7 for a status endpoint: one run's
// status, what `decree status <id> --format json` prints, unchanged.
// Authentication, the budget and the parameters were checked already, so
// an unknown run's 404 is spent from the authenticated budget.
func (s *Server) serveStatus(w http.ResponseWriter, r *http.Request, e *endpoint, values map[string]string) {
	id := config.Substitute(e.run, values)
	run := runstatus.Runner{Decree: s.decree, ProjectDir: s.projectDir, Timeout: s.StatusTimeout}
	out, err := run.Status(r.Context(), id)
	switch {
	case errors.Is(err, runstatus.ErrNotFound):
		writeError(w, http.StatusNotFound, "no such run")
		return
	case err != nil:
		// The route, never the id: parameter values stay out of logs.
		s.Logger.Error("status failed", "route", e.route, "reason", err.Error())
		writeError(w, http.StatusInternalServerError, statusFailed)
		return
	}
	hdr := w.Header()
	hdr.Set("Content-Type", "application/json")
	hdr.Set("X-Content-Type-Options", "nosniff")
	hdr.Set("Cache-Control", "no-cache")
	hdr.Set("Content-Length", strconv.Itoa(len(out)))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		w.Write(out)
	}
}
