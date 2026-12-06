package server

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Timings of the MCP's event stream.
const (
	// mcpEventsMinBackoff and mcpEventsMaxBackoff bound the wait before
	// the socket is dialled again.
	mcpEventsMinBackoff = 100 * time.Millisecond
	mcpEventsMaxBackoff = 5 * time.Second
	// mcpEventsWriteTimeout bounds sending events.subscribe.
	mcpEventsWriteTimeout = 5 * time.Second
	// mcpEventsMaxLine is the longest line decree sends.
	mcpEventsMaxLine = 16 << 20
)

// Run follows decree's run events on a connection of its own to decree's
// socket (`events.subscribe`), whether or not NATS egress runs, and sends
// each subscribed run's resource an update for each event of that run. It
// dials again with backoff whenever the connection drops, and resubscribes
// from the last event it saw. When ctx is done it closes the MCP sessions,
// so their streams end with the HTTP server, and returns.
func (m *MCP) Run(ctx context.Context) {
	defer func() {
		for ss := range m.srv.Sessions() {
			ss.Close()
		}
	}()
	backoff := mcpEventsMinBackoff
	failing := false
	for ctx.Err() == nil {
		subscribed, overflow, err := m.follow(ctx)
		if ctx.Err() != nil {
			return
		}
		if subscribed {
			backoff, failing = mcpEventsMinBackoff, false
		}
		if overflow {
			continue // at once, from the overflow's cursor
		}
		if !failing {
			failing = true
			msg := "closed by the daemon"
			if err != nil {
				msg = err.Error()
			}
			m.logger().Warn("MCP: the event stream from decree's socket ended; subscribing again", "socket", m.sockPath, "error", msg)
		}
		t := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
		backoff = min(backoff*2, mcpEventsMaxBackoff)
	}
}

func (m *MCP) eventCursor() string {
	m.cmu.Lock()
	defer m.cmu.Unlock()
	return m.cursor
}

func (m *MCP) setEventCursor(c string) {
	m.cmu.Lock()
	m.cursor = c
	m.cmu.Unlock()
}

// mcpEvent is a line from the socket: the subscribe's answer, or an
// `event` or `events.overflow` notification.
type mcpEvent struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

// follow is one connection: it subscribes, from the cursor when it has
// one, else from now, and sends a resource update for each event until
// the connection drops, decree sends events.overflow, or ctx is done.
func (m *MCP) follow(ctx context.Context) (subscribed, overflow bool, err error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", m.sockPath)
	if err != nil {
		return false, false, fmt.Errorf("dial: %w", err)
	}
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
		case <-done:
		}
		conn.Close()
	}()

	params := map[string]any{}
	if after := m.eventCursor(); after != "" {
		params["after"] = after
	}
	line, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "events.subscribe", "params": params})
	if err != nil {
		return false, false, fmt.Errorf("encode events.subscribe: %w", err)
	}
	conn.SetWriteDeadline(time.Now().Add(mcpEventsWriteTimeout))
	if _, err := conn.Write(append(line, '\n')); err != nil {
		return false, false, fmt.Errorf("send events.subscribe: %w", err)
	}

	sc := bufio.NewScanner(conn)
	sc.Buffer(make([]byte, 0, 64<<10), mcpEventsMaxLine)
	for sc.Scan() {
		b := sc.Bytes()
		if len(b) == 0 || b[0] != '{' {
			continue
		}
		var msg mcpEvent
		if err := json.Unmarshal(b, &msg); err != nil {
			m.logger().Warn("MCP: unreadable line from decree's socket", "error", err.Error())
			continue
		}
		switch msg.Method {
		case "":
			if string(msg.ID) != "1" {
				continue
			}
			if msg.Error != nil {
				return false, false, fmt.Errorf("events.subscribe: %d %s", msg.Error.Code, msg.Error.Message)
			}
			var res struct {
				Cursor string `json:"cursor"`
			}
			if err := json.Unmarshal(msg.Result, &res); err != nil {
				return false, false, fmt.Errorf("decode the result of events.subscribe: %w", err)
			}
			subscribed = true
			if m.eventCursor() == "" && res.Cursor != "" {
				m.setEventCursor(res.Cursor)
			}
		case "event":
			var n struct {
				Cursor string `json:"cursor"`
				Run    string `json:"run"`
			}
			if err := json.Unmarshal(msg.Params, &n); err != nil {
				m.logger().Warn("MCP: unreadable event notification; skipped", "error", err.Error())
				continue
			}
			if n.Cursor != "" {
				m.setEventCursor(n.Cursor)
			}
			if !runIDParamRE.MatchString(n.Run) {
				continue
			}
			// Only the sessions subscribed to the run hear of it.
			if err := m.srv.ResourceUpdated(ctx, &mcp.ResourceUpdatedNotificationParams{URI: RunURIPrefix + n.Run}); err != nil && !errors.Is(err, context.Canceled) {
				m.logger().Warn("MCP: cannot send a resource update", "error", err.Error())
			}
		case "events.overflow":
			var p struct {
				Cursor string `json:"cursor"`
			}
			if json.Unmarshal(msg.Params, &p) == nil && p.Cursor != "" {
				m.setEventCursor(p.Cursor)
			}
			m.logger().Warn("MCP: fell behind decree's event stream; subscribing again from the cursor")
			return subscribed, true, nil
		}
	}
	return subscribed, false, sc.Err()
}
