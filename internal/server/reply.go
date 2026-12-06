package server

import (
	"context"
	"net/http"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/decreesock"
)

// reply is SPEC.md §4 steps 6–7 for a reply endpoint: it sends decree's
// socket
//
//	reply { to, event, note? }
//
// with the placeholders of to and event substituted, and the body
// unchanged as the note; an empty body sends no note. A reply takes no
// credit: it is not counted against a machine's queue.
func (s *Server) reply(w http.ResponseWriter, r *http.Request, e *endpoint, values map[string]string, note []byte) {
	to := config.Substitute(e.to, values)
	event := config.Substitute(e.event, values)
	p := decreesock.ReplyParams{To: to, Event: event}
	if len(note) > 0 {
		n := string(note)
		p.Note = &n
	}
	p.Traceparent, p.Tracestate = traceContext(r.Header)
	ctx, cancel := context.WithTimeout(context.Background(), s.EmitTimeout)
	defer cancel()
	res, err := s.sock().Reply(ctx, p)
	if err != nil {
		s.socketFailed(w, e, "reply", err, http.StatusConflict, replyFailed)
		return
	}
	logged(r).messageID = res.ID
	writeJSON(w, http.StatusAccepted, map[string]string{
		"id":    res.ID,
		"to":    to,
		"event": event,
	})
}
