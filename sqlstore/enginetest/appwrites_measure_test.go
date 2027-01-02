package enginetest_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore"
)

// Only to measure: who holds the write lock of a SQLite file, and how long a write of the app waits.

// hold is one write transaction, from its lock to the end of its COMMIT.
type lockHold struct {
	Who         string
	From, To    int64 // wall clock, nanoseconds
	SQL, Commit time.Duration
	Stmts       int
	Asked       time.Duration // it waited for the lock
}

type holds struct {
	mu  sync.Mutex
	all []lockHold
}

type mConnector struct {
	d   driver.Driver
	dsn string
	h   *holds
}

func (c mConnector) Driver() driver.Driver { return c.d }
func (c mConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := c.d.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return &mConn{Conn: conn, h: c.h, immediate: strings.Contains(c.dsn, "immediate")}, nil
}

type mConn struct {
	driver.Conn
	h         *holds
	immediate bool
	in, has   bool
	asked     time.Time
	got       time.Time
	who       string
	sql       time.Duration
	n         int
}

func (c *mConn) took(t0 time.Time) {
	if c.in && c.has {
		c.sql += time.Since(t0)
		c.n++
	}
}

func (c *mConn) CheckNamedValue(v *driver.NamedValue) error {
	if in, ok := c.Conn.(driver.NamedValueChecker); ok {
		return in.CheckNamedValue(v)
	}
	return driver.ErrSkip
}

func (c *mConn) BeginTx(ctx context.Context, o driver.TxOptions) (driver.Tx, error) {
	t0 := time.Now()
	tx, err := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, o)
	if err != nil {
		return nil, err
	}
	c.in, c.has, c.sql, c.n, c.asked = true, c.immediate, 0, 0, t0
	c.got, c.who = time.Now(), caller()
	return &mTx{tx, c}, nil
}

func (c *mConn) ExecContext(ctx context.Context, q string, a []driver.NamedValue) (driver.Result, error) {
	t0 := time.Now()
	r, err := c.Conn.(driver.ExecerContext).ExecContext(ctx, q, a)
	if c.in && !c.has && err == nil && !strings.HasPrefix(q, "PRAGMA") {
		c.has, c.got = true, time.Now()
		return r, err
	}
	c.took(t0)
	return r, err
}

func (c *mConn) QueryContext(ctx context.Context, q string, a []driver.NamedValue) (driver.Rows, error) {
	t0 := time.Now()
	r, err := c.Conn.(driver.QueryerContext).QueryContext(ctx, q, a)
	c.took(t0)
	if err != nil {
		return nil, err
	}
	return &mRows{r, c}, nil
}

type mRows struct {
	driver.Rows
	c *mConn
}

func (r *mRows) Next(d []driver.Value) error {
	t0 := time.Now()
	err := r.Rows.Next(d)
	if r.c.in && r.c.has {
		r.c.sql += time.Since(t0)
	}
	return err
}

func (r *mRows) Close() error {
	t0 := time.Now()
	err := r.Rows.Close()
	if r.c.in && r.c.has {
		r.c.sql += time.Since(t0)
	}
	return err
}

type mTx struct {
	driver.Tx
	c *mConn
}

func (t *mTx) end(how func() error) error {
	c, t0 := t.c, time.Now()
	err := how()
	now := time.Now()
	if c.has {
		c.h.mu.Lock()
		c.h.all = append(c.h.all, lockHold{c.who, c.got.UnixNano(), now.UnixNano(), c.sql, now.Sub(t0), c.n, c.got.Sub(c.asked)})
		c.h.mu.Unlock()
	}
	c.in, c.has = false, false
	return err
}
func (t *mTx) Commit() error   { return t.end(t.Tx.Commit) }
func (t *mTx) Rollback() error { return t.end(t.Tx.Rollback) }

// caller names the function of the store that wanted the transaction, with read or write.
func caller() string {
	pc := make([]uintptr, 48)
	frames := runtime.CallersFrames(pc[:runtime.Callers(3, pc)])
	kind := "write"
	for {
		f, more := frames.Next()
		name := f.Function[strings.LastIndex(f.Function, "/")+1:]
		if strings.Contains(name, "sqlstore.(*Store).read") {
			kind = "read"
		}
		if strings.HasPrefix(name, "sqlstore.(*Backend)") || strings.HasPrefix(name, "journal.(*Store)") {
			name = strings.TrimPrefix(strings.TrimPrefix(name, "sqlstore.(*Backend)."), "journal.(*Store).")
			if i := strings.Index(name, "."); i > 0 {
				name = name[:i]
			}
			return kind + " " + name
		}
		if !more {
			return kind + " other"
		}
	}
}

const mBase = "?_pragma=journal_mode(WAL)&_pragma=busy_timeout"

func mOpen(path, more string, h *holds) *sql.DB {
	probe, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		panic(err)
	}
	defer probe.Close()
	return sql.OpenDB(mConnector{probe.Driver(), path + mBase + "(60000)" + more, h})
}

func mMust(err error) {
	if err != nil {
		panic(err)
	}
}

// work is what a worker does.
type mLoad struct {
	kind  string // "signals" or "small"
	slots int
}

var mSig = workflow.NewSignal[int]("join")

func mFlows(done *atomic.Int64) (small, pay workflow.Flow[int, int], sale workflow.Flow[int, int]) {
	act := func(context.Context) (int, error) { return 1, nil }
	small = workflow.Define("small", func(ctx workflow.Ctx, n int) (int, error) {
		for _, name := range []string{"a", "b", "c"} {
			if _, err := workflow.Run(ctx, name, act); err != nil {
				return 0, err
			}
		}
		done.Add(1)
		return n, nil
	})
	pay = workflow.Define("pay", func(ctx workflow.Ctx, n int) (int, error) {
		if _, err := workflow.Run(ctx, "charge", act); err != nil {
			return 0, err
		}
		done.Add(1)
		return n, nil
	})
	sale = workflow.Define("sale", func(ctx workflow.Ctx, n int) (int, error) {
		for i := range n {
			b, err := workflow.Wait(ctx, "join", mSig)
			if err != nil {
				return 0, err
			}
			if _, err := workflow.Spawn(ctx, "pay", pay, []int{b}); err != nil {
				return 0, err
			}
			if err := workflow.Progress(ctx, map[string]int{"buyers": i}); err != nil {
				return 0, err
			}
		}
		return n, nil
	}, workflow.Accepts(mSig))
	return small, pay, sale
}

func mWorker(ctx context.Context, db *sql.DB, slots int, done *atomic.Int64) (eng *engine.Engine, stop func()) {
	st, err := sqlstore.Open(db, sqlite.Dialect{})
	mMust(err)
	mMust(st.Migrate(ctx))
	eng = engine.New(st.Backend())
	w := eng.Worker(engine.Slots(slots))
	small, pay, sale := mFlows(done)
	mMust(w.Register(small, pay, sale))
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() { _ = w.Start(ctx) })
	return eng, func() { cancel(); wg.Wait() }
}

// appWrites has n goroutines write one row each time, with a short pause between, until stop ends.
func appWrites(db *sql.DB, n int, poll bool, stop <-chan struct{}) []time.Duration {
	var (
		mu  sync.Mutex
		out []time.Duration
		wg  sync.WaitGroup
	)
	for range n {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				case <-time.After(10 * time.Millisecond):
				}
				t0 := time.Now()
				for {
					_, err := db.Exec("INSERT INTO app_sales (what) VALUES ('beans')")
					var code interface{ Code() int }
					if poll && errors.As(err, &code) && code.Code()&0xff == 5 {
						time.Sleep(time.Millisecond)
						continue
					}
					mMust(err)
					break
				}
				mu.Lock()
				out = append(out, time.Since(t0))
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return out
}

func appHandle(path string, poll bool) *sql.DB {
	wait := "(60000)"
	if poll {
		wait = "(0)"
	}
	db, err := sql.Open("sqlite", path+mBase+wait)
	mMust(err)
	return db
}

type childSaid struct {
	Waits []time.Duration
	Holds []lockHold
	Did   int64
}

// TestMeasureChild is the other program of TestMeasureAppWrites.
func TestMeasureChild(t *testing.T) {
	role := os.Getenv("WF_ROLE")
	if role == "" {
		t.Skip("only as a child")
	}
	path, stop := os.Getenv("WF_FILE"), make(chan struct{})
	go func() { _, _ = io.Copy(io.Discard, os.Stdin); close(stop) }()
	var said childSaid
	if role == "app" {
		said.Waits = appWrites(appHandle(path, false), 1, false, stop)
	} else {
		var h holds
		var done atomic.Int64
		_, end := mWorker(context.Background(), mOpen(path, os.Getenv("WF_MORE"), &h), 10, &done)
		<-stop
		end()
		said.Holds, said.Did = h.all, done.Load()
	}
	b, err := json.Marshal(said)
	mMust(err)
	mMust(os.WriteFile(os.Getenv("WF_OUT"), b, 0o600))
}

func child(t *testing.T, role, path, more string) (end func() childSaid) {
	out := filepath.Join(t.TempDir(), role+".json")
	c := exec.Command(os.Args[0], "-test.run=^TestMeasureChild$", "-test.count=1")
	c.Env = append(os.Environ(), "WF_ROLE="+role, "WF_FILE="+path, "WF_OUT="+out, "WF_MORE="+more)
	in, err := c.StdinPipe()
	mMust(err)
	c.Stdout, c.Stderr = io.Discard, os.Stderr
	mMust(c.Start())
	return func() (said childSaid) {
		_ = in.Close()
		mMust(c.Wait())
		b, err := os.ReadFile(out)
		mMust(err)
		mMust(json.Unmarshal(b, &said))
		return said
	}
}

func at(xs []time.Duration, part float64) time.Duration {
	if len(xs) == 0 {
		return 0
	}
	slices.Sort(xs)
	return xs[min(int(float64(len(xs))*part), len(xs)-1)].Round(10 * time.Microsecond)
}

type mCase struct {
	name  string
	load  string // signals, small
	slots int
	app   string // none, same, second, poll, process
	two   bool
	more  string
}

func (c mCase) round(t *testing.T, size int) (took time.Duration, waits []time.Duration, all []lockHold, other int64) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "shop.db")
	var h holds
	var done atomic.Int64
	db := mOpen(path, c.more, &h)
	defer db.Close()
	_, err := db.Exec("CREATE TABLE app_sales (id INTEGER PRIMARY KEY, what TEXT)")
	mMust(err)
	eng, endWorker := mWorker(ctx, db, c.slots, &done)
	small, _, sale := mFlows(&done)
	var ref workflow.RunRef
	want := int64(size)
	if c.load == "signals" {
		hd, err := sale.Start(ctx, eng, size)
		mMust(err)
		ref = hd.Ref()
	}
	var endTwo func() childSaid
	if c.two {
		endTwo = child(t, "worker", path, c.more)
		time.Sleep(time.Second) // it is up
	}
	stop, ended := make(chan struct{}), make(chan []time.Duration, 1)
	var endApp func() childSaid
	switch c.app {
	case "none":
		ended <- nil
	case "same":
		go func() { ended <- appWrites(db, 1, false, stop) }()
	case "second", "poll":
		app := appHandle(path, c.app == "poll")
		defer app.Close()
		go func() { ended <- appWrites(app, 1, c.app == "poll", stop) }()
	case "many conns", "one conn":
		app := appHandle(path, false)
		defer app.Close()
		app.SetMaxIdleConns(20)
		if c.app == "one conn" {
			app.SetMaxOpenConns(1)
		}
		go func() { ended <- appWrites(app, 20, false, stop) }()
	case "process":
		endApp = child(t, "app", path, "")
		time.Sleep(500 * time.Millisecond)
	}
	h.mu.Lock()
	h.all = nil
	h.mu.Unlock()
	begun := time.Now()
	if c.load == "signals" {
		for i := range size {
			go func() { mMust(workflow.Send(ctx, eng, ref, mSig, i)) }()
		}
	} else {
		var wg sync.WaitGroup
		for k := range 4 {
			wg.Go(func() {
				for i := k; i < size; i += 4 {
					_, err := small.Start(ctx, eng, i)
					mMust(err)
				}
			})
		}
		wg.Wait()
	}
	if c.two {
		for {
			var n int64
			mMust(db.QueryRow("SELECT COUNT(*) FROM flow_runs WHERE status IN ('queued', 'running')").Scan(&n))
			if n == 0 && done.Load() > 0 {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
	} else {
		for done.Load() < want {
			time.Sleep(2 * time.Millisecond)
		}
	}
	took = time.Since(begun)
	close(stop)
	if endApp != nil {
		waits = endApp().Waits
	} else {
		waits = <-ended
	}
	endWorker()
	if endTwo != nil {
		said := endTwo()
		h.all, other = append(h.all, said.Holds...), said.Did
	}
	from, to := begun.UnixNano(), begun.Add(took).UnixNano()
	for _, x := range h.all {
		if x.From >= from && x.To <= to {
			all = append(all, x)
		}
	}
	return took, waits, all, other
}

func (c mCase) measure(t *testing.T, rounds, size int) {
	var tooks, waits, gaps, ds []time.Duration
	var held, whole time.Duration
	by := map[string][]lockHold{}
	var others []int64
	var wgap time.Duration
	for range rounds {
		took, w, all, other := c.round(t, size)
		tooks, waits, whole, others = append(tooks, took), append(waits, w...), whole+took, append(others, other)
		slices.SortFunc(all, func(a, b lockHold) int { return int(a.From - b.From) })
		for i, x := range all {
			d := time.Duration(x.To - x.From)
			held += d
			ds = append(ds, d)
			by[x.Who] = append(by[x.Who], x)
			if i > 0 {
				g := time.Duration(x.From - all[i-1].To)
				gaps = append(gaps, g)
				if g > 0 {
					wgap += g
				}
			}
		}
	}
	over := 0
	for _, w := range waits {
		if w > time.Second {
			over++
		}
	}
	fmt.Printf("CASE %-34s took med=%v all=%v | app n=%d p50=%v p99=%v max=%v over1s=%d | held=%d%% holds=%d med=%v p99=%v max=%v | gap med=%v p90=%v p99=%v max=%v gaps=%d%% other=%v\n",
		c.name, at(tooks, .5), rounded(tooks), len(waits), at(waits, .5), at(waits, .99), at(waits, 1), over, 100*held/whole, len(ds), at(ds, .5), at(ds, .99), at(ds, 1),
		at(gaps, .5), at(gaps, .9), at(gaps, .99), at(gaps, 1), 100*wgap/whole, others)
	names := make([]string, 0, len(by))
	sum := func(xs []lockHold) (d time.Duration) {
		for _, x := range xs {
			d += time.Duration(x.To - x.From)
		}
		return d
	}
	for k := range by {
		names = append(names, k)
	}
	slices.SortFunc(names, func(a, b string) int { return int(sum(by[b]) - sum(by[a])) })
	for _, k := range names {
		var d, sq, co, gos []time.Duration
		n := 0
		var tsq, tco, tgo time.Duration
		for _, x := range by[k] {
			l := time.Duration(x.To - x.From)
			g := l - x.SQL - x.Commit
			d, sq, co, gos = append(d, l), append(sq, x.SQL), append(co, x.Commit), append(gos, g)
			n += x.Stmts
			tsq, tco, tgo = tsq+x.SQL, tco+x.Commit, tgo+g
		}
		s := sum(by[k])
		fmt.Printf("  HOLD %-22s n=%-6d held=%-8v of=%2d%% | med=%-8v p99=%-8v max=%-8v | sql=%2d%% commit=%2d%% go=%2d%% | commit med=%v p99=%v max=%v | go p99=%v max=%v | stmts=%.1f\n",
			k, len(d), s.Round(time.Millisecond), 100*s/max(held, 1), at(d, .5), at(d, .99), at(d, 1), 100*tsq/s, 100*tco/s, 100*tgo/s,
			at(co, .5), at(co, .99), at(co, 1), at(gos, .99), at(gos, 1), float64(n)/float64(len(d)))
	}
}

func rounded(xs []time.Duration) (out []string) {
	for _, x := range xs {
		out = append(out, x.Round(time.Millisecond).String())
	}
	return out
}

// TestMeasureRests plays the store with rests of several lengths in turns, each in a process of its own.

// 20 writers of the app beside a busy worker: on 20 connections, and on one.
func TestMeasureOneConnection(t *testing.T) {
	for _, more := range []string{"", "&_txlock=immediate"} {
		tooks, longest, all := map[string][]time.Duration{}, map[string][]time.Duration{}, map[string][]time.Duration{}
		for r := range 10 {
			apps := []string{"many conns", "one conn"}
			if r%2 == 1 {
				slices.Reverse(apps)
			}
			for _, app := range apps {
				took, waits, _, _ := mCase{"", "small", 10, app, false, more}.round(t, 1600)
				tooks[app] = append(tooks[app], took)
				longest[app] = append(longest[app], at(waits, 1))
				all[app] = append(all[app], waits...)
			}
		}
		for _, app := range []string{"many conns", "one conn"} {
			fmt.Printf("CROWD %-18q %-10s worker med=%v | app writes=%d med=%v p99=%v longest: med=%v max=%v\n", more, app,
				at(tooks[app], .5), len(all[app]), at(all[app], .5), at(all[app], .99), at(longest[app], .5), at(longest[app], 1))
		}
	}
}
