package enginetest_test

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// proxy is a TCP proxy in front of Postgres that a test controls: it is the
// network between one worker and the database.
type proxy struct {
	ln             net.Listener
	network, addr  string // the real database
	mu             sync.Mutex
	state          linkState
	inside, before string        // swallowInside: when to go silent
	told           bell          // of a new state
	stop           string        // stopAt: the packet with this text waits
	most           int           // atMost: what one connection may send, 0: no bound
	left           int           // stopAfter: how many bytes still go by
	stopped        chan struct{} // closed when a packet waits
	goOn           chan struct{} // until this is closed
	conns          map[net.Conn]bool
	ended          bool
	wg             sync.WaitGroup
}

type linkState int

const (
	linkUp     linkState = iota
	linkCut              // connections are closed, new ones are closed at once
	linkSilent           // every packet is lost and nobody is told: connections stay open
	linkInside           // silent from the middle of a renewal on (swallowInside)
)

// newProxy starts a proxy to the Postgres at dsn. The engine it returns opens
// stores that reach the database only through it.
func newProxy(t *testing.T, dsn string) (*proxy, enginetest.Engine) {
	t.Helper()
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal("the Postgres address does not parse") // never the error: it may quote the address
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &proxy{ln: ln, conns: map[net.Conn]bool{}}
	p.network, p.addr = pgconn.NetworkAddress(cfg.Host, cfg.Port)
	cfg.DialFunc = func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
	}
	cfg.RuntimeParams["application_name"] = p.session()
	through := stdlib.RegisterConnConfig(cfg)
	p.wg.Go(p.accept)
	t.Cleanup(func() {
		p.end()
		stdlib.UnregisterConnConfig(through)
	})
	return p, enginetest.Postgres(through)
}

// session is the application_name of the connections through the proxy.
func (p *proxy) session() string { return "through " + p.ln.Addr().String() }

func (p *proxy) accept() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.wg.Go(func() { p.serve(c) })
	}
}

// hold notes a connection the proxy closes at its end; false: it has ended.
func (p *proxy) hold(c net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ended || p.state == linkCut {
		_ = c.Close()
		return false
	}
	p.conns[c] = true
	return true
}

func (p *proxy) serve(client net.Conn) {
	if !p.hold(client) {
		return
	}
	if p.now() == linkSilent { // the connection request is lost too: it gets no answer
		drain(client)
		return
	}
	server, err := net.Dial(p.network, p.addr)
	if err != nil {
		_ = client.Close()
		return
	}
	if !p.hold(server) {
		_ = client.Close()
		return
	}
	lost := new(silence)
	p.wg.Go(func() { p.copy(client, server, lost, false) })
	p.copy(server, client, lost, true)
}

// silence says that one connection lost a packet: it never works again, also
// when the link is up again.
type silence struct {
	mu sync.Mutex
	on bool
}

func (s *silence) set() { s.mu.Lock(); s.on = true; s.mu.Unlock() }

func (s *silence) is() bool { s.mu.Lock(); defer s.mu.Unlock(); return s.on }

// copy passes packets on until a side closes. While the link is silent it
// drops them, and it does not pass on that a side closed: the other side
// never hears of it, as when a cable is pulled.
func (p *proxy) copy(to, from net.Conn, lost *silence, up bool) {
	buf := make([]byte, 64<<10)
	seen := false // up: a packet with p.inside went by
	sent := 0
	for {
		n, err := from.Read(buf)
		if sent += n; up && p.isTooMuch(sent) {
			drain(from)
			_, _ = to.Close(), from.Close()
			return
		}
		if n > 0 && up {
			seen = p.watch(buf[:n], seen, lost)
		}
		if p.now() == linkSilent {
			lost.set()
		}
		if lost.is() {
			drain(from)
			return
		}
		if n > 0 {
			if _, werr := to.Write(buf[:n]); werr != nil {
				err = werr
			}
		}
		if err != nil {
			_, _ = to.Close(), from.Close()
			return
		}
	}
}

// watch holds the packet to the database that stopAt names, and makes the link
// silent at the one swallowInside names.
func (p *proxy) watch(b []byte, seen bool, lost *silence) bool {
	p.mu.Lock()
	var wait chan struct{}
	full := false
	if p.left > 0 {
		p.left = max(0, p.left-len(b))
		full = p.left == 0
	}
	if full || p.stop != "" && bytes.Contains(b, []byte(p.stop)) {
		p.stop, wait = "", p.goOn
		close(p.stopped)
	}
	if p.inside != "" {
		if seen && bytes.Contains(b, []byte(p.before)) {
			p.state, p.inside = linkSilent, ""
			p.told.ring()
			lost.set()
		}
		seen = seen || bytes.Contains(b, []byte(p.inside))
	}
	p.mu.Unlock()
	if wait != nil {
		<-wait
	}
	return seen
}

func drain(c net.Conn) {
	buf := make([]byte, 4<<10)
	for {
		if _, err := c.Read(buf); err != nil {
			return // the other side of the pair is closed at the proxy's end
		}
	}
}

func (p *proxy) now() linkState {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state
}

// set changes the link. A cut closes every connection there is.
func (p *proxy) set(s linkState) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state = s
	p.told.ring()
	if s == linkCut {
		p.closeAll()
	}
}

// stopAt holds the next packet to the database with text in it, and what follows
// it on its connection, until goOn is called; stopped is closed when it came.
func (p *proxy) stopAt(text string) (stopped <-chan struct{}, goOn func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	free := make(chan struct{})
	p.stop, p.stopped, p.goOn = text, make(chan struct{}), free
	return p.stopped, sync.OnceFunc(func() { close(free) })
}

// stopAfter is stopAt for the packet that brings what is sent to the database, from
// now on, to size bytes: the middle of a big statement.
func (p *proxy) stopAfter(size int) (stopped <-chan struct{}, goOn func()) {
	stopped, goOn = p.stopAt("")
	p.mu.Lock()
	defer p.mu.Unlock()
	p.left = size
	return stopped, goOn
}

// atMost makes the line too slow for a big statement: a connection that has sent size
// bytes to the database gets no more through, until its client gives up. Others work.
func (p *proxy) atMost(size int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.most = size
}

func (p *proxy) isTooMuch(sent int) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.most > 0 && sent > p.most
}

// swallowInside makes the link silent in the middle of a transaction: on the
// connection that sent text, just before the next packet that holds before.
func (p *proxy) swallowInside(text, before string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.inside, p.before = text, before
}

func (p *proxy) closeAll() {
	for c := range p.conns {
		_ = c.Close()
		delete(p.conns, c)
	}
}

// end closes the proxy and every connection, so no session stays behind on
// the server.
func (p *proxy) end() {
	p.mu.Lock()
	p.ended = true
	p.closeAll()
	p.mu.Unlock()
	if err := p.ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		panic(err)
	}
	p.wg.Wait()
}
