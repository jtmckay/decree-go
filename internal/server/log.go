package server

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/tracectx"
)

// requestRecord is what the handlers add to a request's log record.
type requestRecord struct {
	// route is the configured pattern that matched, never the raw path,
	// so parameter values stay out of the logs (SPEC.md §9).
	route string
	// messageID is the id of the message queued, if any.
	messageID string
}

type requestRecordKey struct{}

// logged returns the log record of a request that ServeHTTP routed. A
// request that did not come through ServeHTTP gets a record no one logs.
func logged(r *http.Request) *requestRecord {
	if rec, ok := r.Context().Value(requestRecordKey{}).(*requestRecord); ok {
		return rec
	}
	return &requestRecord{}
}

// statusWriter remembers the status of the response.
type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

// logRequest writes the one record of a request (SPEC.md §9). It holds no
// secret, body or parameter value: the route is the configured pattern,
// and the trace id is only the id from a valid traceparent.
func (s *Server) logRequest(r *http.Request, rec *requestRecord, status int, d time.Duration) {
	if status == 0 {
		status = http.StatusOK
	}
	attrs := []slog.Attr{
		slog.String("method", r.Method),
		slog.String("route", rec.route),
		slog.Int("status", status),
		slog.Float64("duration_ms", float64(d.Microseconds())/1000),
	}
	if rec.messageID != "" {
		attrs = append(attrs, slog.String("message_id", rec.messageID))
	}
	if tp, ok := traceparent(r.Header); ok {
		attrs = append(attrs, slog.String("trace_id", traceID(tp)))
	}
	s.Logger.LogAttrs(r.Context(), slog.LevelInfo, "request", attrs...)
}

// traceID is the trace-id field of a valid traceparent.
func traceID(traceparent string) string {
	return tracectx.TraceID(traceparent)
}

// LogRoutes writes one startup record per route: its method, its pattern,
// its action and, for an emit or read endpoint, its machine; then
// /healthz and, when it is on, /openapi.json, with reserved=true (SPEC.md
// §9). It warns when MCP is served and no endpoint is a tool of it.
func (s *Server) LogRoutes() {
	for _, e := range s.endpoints {
		if e.action == config.ActionRead {
			s.Logger.Info("route", "method", http.MethodGet, "route", e.route, "action", e.action, "machine", e.machine)
			continue
		}
		if e.action == config.ActionReply {
			s.Logger.Info("route", "method", http.MethodPost, "route", e.route, "action", e.action)
			continue
		}
		if e.action == config.ActionStatus {
			s.Logger.Info("route", "method", http.MethodGet, "route", e.route, "action", e.action)
			continue
		}
		s.Logger.Info("route", "method", http.MethodPost, "route", e.route, "action", e.action, "machine", e.machine)
	}
	for _, p := range s.reserved {
		s.Logger.Info("route", "method", http.MethodGet, "route", p, "reserved", true)
	}
	if st := s.mcpState; st != nil && len(st.emits)+len(st.reads) == 0 {
		s.Logger.Warn("no endpoint sets mcp: true, so MCP offers no emit or read tool", "route", s.mcpRoute)
	}
}

// Unwrap is the ResponseWriter it wraps, so http.ResponseController
// reaches its Flush: the MCP endpoint streams server-sent events.
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// Flush sends what was written so far, when the wrapped writer can.
func (w *statusWriter) Flush() {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	http.NewResponseController(w.ResponseWriter).Flush()
}
