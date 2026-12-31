package sqltest

import (
	"net"
	"os"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fault is how a line breaks: at the first message a client sends that
// matches word. It is dropped, or passed on and only its answer lost; and
// from then on that connection is closed, or silent and open like one behind
// a dead network, and so is every new one until heal. With flood it goes
// silent in the middle of an answer of so many bytes instead. With stall it
// stops in the middle of the first big message a client sends, and passes the
// rest on, with nothing lost, once healed: a slow line.
type fault struct {
	word         *regexp.Regexp
	after        *regexp.Regexp // once the connection sent a message that matches this
	pass, silent bool
	flood        int
	stall        bool
}

// proxy stands between a store and its server.
type proxy struct {
	fault
	driver, dsn string
	fired, dead atomic.Bool
	heard       atomic.Pointer[time.Time] // when the server last heard from the client whose line broke
	broke       chan struct{}             // closed as the line breaks, after heard is set
	healed      chan struct{}             // closed by the first heal
	heals       sync.Once
	l           net.Listener
	quit        chan struct{}
}

var dsnHost = regexp.MustCompile(`[0-9.a-z-]+:[0-9]+([/)])`)

func newProxy(t *testing.T, e engine, dsn string, f fault) *proxy {
	t.Helper()
	host := dsnHost.FindString(dsn)
	if host == "" {
		t.Skip("the DSN has no host and port to stand in front of")
	}
	l, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &proxy{fault: f, driver: e.driver, l: l, broke: make(chan struct{}), healed: make(chan struct{}), quit: make(chan struct{})}
	p.dsn = strings.Replace(dsn, host, l.Addr().String()+host[len(host)-1:], 1)
	t.Cleanup(func() { l.Close(); close(p.quit) })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go p.serve(c, host[:len(host)-1])
		}
	}()
	return p
}

// breaks reports whether the line breaks now: it does once. last is when its
// client last said something the server heard.
func (p *proxy) breaks(last *atomic.Pointer[time.Time]) bool {
	if !p.fired.CompareAndSwap(false, true) {
		return false
	}
	p.heard.Store(last.Load())
	close(p.broke)
	return true
}

// heal lets new connections through; the old ones stay dead.
func (p *proxy) heal() {
	p.dead.Store(false)
	p.heals.Do(func() { close(p.healed) })
}

func (p *proxy) serve(c net.Conn, to string) {
	defer c.Close()
	if p.dead.Load() {
		<-p.quit
		return
	}
	up, err := net.Dial("tcp", to)
	if err != nil {
		return
	}
	defer up.Close()
	if p.flood > 0 { // the server's end shall not have room for a large answer
		_ = up.(*net.TCPConn).SetReadBuffer(64 << 10)
	}
	var broken, armed atomic.Bool
	armed.Store(p.after == nil)
	var last atomic.Pointer[time.Time]
	say := func(b []byte) {
		now := time.Now()
		last.Store(&now)
		_, _ = up.Write(b)
	}
	var answer atomic.Int64 // its bytes so far
	go func() {             // answers
		b := make([]byte, 64<<10)
		for {
			n, err := up.Read(b)
			if broken.Load() || p.dead.Load() {
				return
			}
			if err != nil {
				c.Close()
				return
			}
			if p.flood > 0 && armed.Load() && answer.Add(int64(n)) > int64(p.flood) && p.breaks(&last) {
				broken.Store(true)
				p.dead.Store(true)
				return
			}
			_, _ = c.Write(b[:n])
		}
	}()
	b := make([]byte, 64<<10)
	for {
		n, err := c.Read(b)
		if err != nil {
			if broken.Load() { // the server does not hear of it
				<-p.quit
			}
			return
		}
		answer.Store(0)
		if p.stall {
			say(b[:n])
			if n > len(b)/4 && p.breaks(&last) {
				select {
				case <-p.healed:
				case <-p.quit:
					return
				}
			}
			continue
		}
		sent := strings.ToLower(string(b[:n]))
		if !armed.Load() && p.after.MatchString(sent) {
			armed.Store(true)
		}
		if p.dead.Load() || armed.Load() && p.flood == 0 && p.word.MatchString(sent) && p.breaks(&last) {
			broken.Store(true)
			if p.silent {
				p.dead.Store(true)
			}
			if p.pass {
				_, _ = up.Write(b[:n])
			}
			if p.silent {
				<-p.quit
			}
			return
		}
		say(b[:n])
	}
}

// dsnOf is an engine's DSN.
func dsnOf(name string) string {
	for _, e := range engines {
		if e.name == name {
			return os.Getenv(e.env)
		}
	}
	return ""
}
