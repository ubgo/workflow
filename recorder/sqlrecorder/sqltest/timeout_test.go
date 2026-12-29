package sqltest

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"net"
	"os"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
)

const stuckAfter = 300 * time.Millisecond

// writes are the store's writes; each has something to do on a store that
// holds the ended run "a" and the orphan call of "ghost".
var writes = map[string]func(s recorder.Store) error{
	"PutRun": func(s recorder.Store) error {
		return s.PutRun(context.Background(), recorder.Run{ID: "a", Status: workflow.StatusDone, At: at.Add(1), Ended: at})
	},
	"PutCalls": func(s recorder.Store) error {
		return s.PutCalls(context.Background(), "a", []recorder.Call{{Instance: "i", Attempt: 1, Key: "a#0", Status: journal.StatusDone, At: at.Add(1)}})
	},
	"Prune, dropping": func(s recorder.Store) error {
		ret := dropAfterHour
		ret.PerFlow = map[string]recorder.Rule{"keeps orphans": {}}
		_, err := s.Prune(context.Background(), pruneAt, ret)
		return err
	},
	"Prune, trimming": func(s recorder.Store) error {
		_, err := s.Prune(context.Background(), pruneAt, trimAfterHour)
		return err
	},
	"Prune, orphans": func(s recorder.Store) error {
		_, err := s.Prune(context.Background(), pruneAt, dropAfterHour)
		return err
	},
}

func endsStuck(t *testing.T, write func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- write() }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "no progress") {
			t.Fatalf("got %v, want the write timeout", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the write still hangs")
	}
}

// A lock somebody keeps ends every write after the timeout, not never.
func TestWriteTimeoutOnALock(t *testing.T) {
	eachRig(t, func(t *testing.T, r rig) {
		r.ended(t, "a", at)
		r.call(t, "ghost", "a#0", at)
		s, err := sqlrecorder.New(r.db, r.dialect, sqlrecorder.WithPrefix(r.prefix), sqlrecorder.WithWriteTimeout(stuckAfter))
		if err != nil {
			t.Fatal(err)
		}
		tx, err := r.db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		for _, lock := range []string{r.lockRun("a"), r.lockCalls("ghost")} {
			if _, err := tx.Exec(lock); err != nil {
				t.Fatal(err)
			}
		}
		for name, w := range writes {
			t.Run(name, func(t *testing.T) { endsStuck(t, func() error { return w(s) }) })
		}
	})
}

// A connection whose other end goes silent ends every write, wherever in its
// transaction that happens: also at the commit, which takes no ctx.
func TestWriteTimeoutOnADeadConnection(t *testing.T) {
	eachRig(t, func(t *testing.T, r rig) {
		for _, on := range []string{"runs", "commit"} {
			for name, w := range writes {
				t.Run(name+" at "+on, func(t *testing.T) {
					if _, err := r.db.Exec("DELETE FROM " + r.prefix + "calls"); err != nil {
						t.Fatal(err)
					}
					r.ended(t, "a", at)
					r.call(t, "ghost", "a#0", at)
					p := newProxy(t, r.dialect.Name(), true)
					db, err := sql.Open(p.driver, p.dsn)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { p.close(); db.Close() })
					s, err := sqlrecorder.New(db, r.dialect, sqlrecorder.WithPrefix(r.prefix), sqlrecorder.WithWriteTimeout(stuckAfter))
					if err != nil {
						t.Fatal(err)
					}
					// a transaction has begun, so the prune's reads before it pass
					p.dieAt(on)
					endsStuck(t, func() error { return w(s) })
				})
			}
		}
	})
}

// proxy stands between a store and its database, and goes silent, with its
// connections open, once a client's transaction sends a given word.
type proxy struct {
	driver, dsn string
	l           net.Listener
	word        atomic.Value
	inTx        bool // only a word sent once a transaction began counts
	dead        atomic.Bool
	quit        chan struct{}
}

var dsnHost = regexp.MustCompile(`[0-9.a-z-]+:[0-9]+([/)])`)

func newProxy(t *testing.T, name string, inTx bool) *proxy {
	t.Helper()
	p := &proxy{inTx: inTx, quit: make(chan struct{})}
	p.word.Store("")
	dsn := dsnOf(name)
	p.driver = map[string]string{"postgres": "pgx", "mysql": "mysql"}[name]
	host := dsnHost.FindString(dsn)
	if host == "" {
		t.Skip("the DSN has no host and port to stand in front of")
	}
	end := host[len(host)-1:]
	l, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	p.l, p.dsn = l, strings.Replace(dsn, host, l.Addr().String()+end, 1)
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

// dsnOf is an engine's DSN.
func dsnOf(name string) string {
	for _, e := range engines {
		if e.name == name {
			return os.Getenv(e.env)
		}
	}
	return ""
}

func (p *proxy) dieAt(word string) { p.word.Store(word) }

func (p *proxy) close() { p.l.Close(); close(p.quit) }

func (p *proxy) serve(c net.Conn, to string) {
	defer c.Close()
	up, err := net.Dial("tcp", to)
	if err != nil {
		return
	}
	defer up.Close()
	go func() { // answers
		b := make([]byte, 64<<10)
		for {
			n, err := up.Read(b)
			if err != nil || p.dead.Load() {
				return
			}
			_, _ = c.Write(b[:n])
		}
	}()
	b, begun := make([]byte, 64<<10), !p.inTx
	for {
		n, err := c.Read(b)
		if err != nil {
			return
		}
		sent := bytes.ToLower(b[:n])
		begun = begun || bytes.Contains(sent, []byte("begin")) || bytes.Contains(sent, []byte("start transaction"))
		word := p.word.Load().(string)
		if p.dead.Load() || begun && word != "" && !bytes.Contains(sent, []byte("begin")) && bytes.Contains(sent, []byte(word)) {
			p.dead.Store(true)
			<-p.quit
			return
		}
		_, _ = up.Write(b[:n])
	}
}

// A write that ended stuck does not hold its rows on: its session ends, on
// MySQL once innodb_lock_wait_timeout of the DSN is over, though what it
// waited for is still held.
func TestStuckWriteLetsItsRowsGo(t *testing.T) {
	eachRig(t, func(t *testing.T, r rig) {
		r.ended(t, "a", at)
		dsn := dsnOf(r.dialect.Name())
		driver := "pgx"
		if r.dialect.Name() == "mysql" {
			driver, dsn = "mysql", dsn+"&innodb_lock_wait_timeout=1"
		}
		db, err := sql.Open(driver, dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		s, err := sqlrecorder.New(db, r.dialect, sqlrecorder.WithPrefix(r.prefix), sqlrecorder.WithWriteTimeout(stuckAfter))
		if err != nil {
			t.Fatal(err)
		}
		tx, err := r.db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		if _, err := tx.Exec(r.lockCalls("a")); err != nil {
			t.Fatal(err)
		}
		endsStuck(t, func() error { return writes["PutCalls"](s) })
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		start := time.Now()
		if _, err := r.db.ExecContext(ctx, "UPDATE "+r.prefix+"runs SET trimmed = 0 WHERE id = 'a'"); err != nil {
			t.Fatalf("the run is still held after %s: %v", time.Since(start), err)
		}
		t.Logf("the run is free after %s", time.Since(start))
	})
}
