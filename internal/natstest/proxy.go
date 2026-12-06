package natstest

import (
	"bytes"
	"net"
	"regexp"
	"sync"
	"testing"
)

// Proxy forwards TCP connections to a NATS server, and can block the
// connections of one client name in both directions, as a network that
// stops carrying them without closing them.
type Proxy struct {
	// URL is the proxy's client URL.
	URL string

	ln       net.Listener
	upstream string

	mu      sync.Mutex
	blocked map[string]bool
	changed chan struct{}
	conns   []*proxyConn
}

type proxyConn struct {
	client, server net.Conn
	// name is the client's name from its CONNECT, "" until read.
	name string
}

// connectNameRE finds the client name in a CONNECT line.
var connectNameRE = regexp.MustCompile(`"name":"([^"]*)"`)

// Proxy starts a proxy to s until the test ends.
func (s *Server) Proxy(t testing.TB) *Proxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &Proxy{
		URL:      "nats://" + ln.Addr().String(),
		ln:       ln,
		upstream: s.Addr().String(),
		blocked:  map[string]bool{},
		changed:  make(chan struct{}),
	}
	go p.accept()
	t.Cleanup(p.close)
	return p
}

func (p *Proxy) accept() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		u, err := net.Dial("tcp", p.upstream)
		if err != nil {
			c.Close()
			continue
		}
		pc := &proxyConn{client: c, server: u}
		p.mu.Lock()
		p.conns = append(p.conns, pc)
		p.mu.Unlock()
		go p.pipe(pc, u, c, true)
		go p.pipe(pc, c, u, false)
	}
}

// pipe copies src to dst, holding each chunk while the connection's
// client name is blocked. fromClient reads the client's CONNECT.
func (p *Proxy) pipe(pc *proxyConn, dst, src net.Conn, fromClient bool) {
	defer dst.Close()
	defer src.Close()
	buf := make([]byte, 32<<10)
	var head []byte
	for {
		n, err := src.Read(buf)
		if n > 0 {
			if fromClient && len(head) < 4096 {
				head = append(head, buf[:n]...)
				if i := bytes.Index(head, []byte("CONNECT ")); i >= 0 {
					if m := connectNameRE.FindSubmatch(head[i:]); m != nil {
						p.mu.Lock()
						pc.name = string(m[1])
						p.mu.Unlock()
					}
				}
			}
			p.wait(pc)
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// wait returns once pc's client name is not blocked.
func (p *Proxy) wait(pc *proxyConn) {
	for {
		p.mu.Lock()
		blocked, ch := pc.name != "" && p.blocked[pc.name], p.changed
		p.mu.Unlock()
		if !blocked {
			return
		}
		<-ch
	}
}

// Block stops carrying the connections of the client named name, now and
// later; Unblock carries them again.
func (p *Proxy) Block(name string) { p.set(name, true) }

// Unblock carries the connections of the client named name again.
func (p *Proxy) Unblock(name string) { p.set(name, false) }

func (p *Proxy) set(name string, blocked bool) {
	p.mu.Lock()
	p.blocked[name] = blocked
	close(p.changed)
	p.changed = make(chan struct{})
	p.mu.Unlock()
}

// Names are the client names of the connections so far, in order.
func (p *Proxy) Names() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for _, c := range p.conns {
		out = append(out, c.name)
	}
	return out
}

func (p *Proxy) close() {
	p.ln.Close()
	p.mu.Lock()
	conns := p.conns
	for k := range p.blocked {
		p.blocked[k] = false
	}
	close(p.changed)
	p.changed = make(chan struct{})
	p.mu.Unlock()
	for _, c := range conns {
		c.client.Close()
		c.server.Close()
	}
}
