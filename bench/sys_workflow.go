package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/ubgo/sqlb"
	"github.com/ubgo/sqlb/pg"
	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/pgnotify"
	_ "modernc.org/sqlite" // registers "sqlite"
)

// prefix is the table prefix of every bench store: the database or file is
// the bench's own, so the prefix only names the tables for the seeding SQL.
const prefix = "bench_"

// Flow names.
const (
	flowJob     = "bench-job"     // a plain job: a flow with no saved calls
	flowBacklog = "bench-backlog" // a plain job no measured worker serves
	flowHold    = "bench-hold"    // parks on a signal while holding a limit slot
	flowLimited = "bench-limited" // a plain job under the same limit key
	flowCalls   = "bench-calls"   // a flow of N saved calls
	limitKey    = "bench:shared"
	limitMax    = 10_000_000
)

var goSignal = workflow.NewSignal[int]("go")

// wfStore is sqlstore on one database: a Postgres database of its own or a
// SQLite file of its own, removed by close.
type wfStore struct {
	engine string // "postgres" or "sqlite"
	pg     *pgServer
	dbName string // Postgres
	dir    string // SQLite
	opts   storeOpts
	store  *sqlstore.Store   // the first, and the one the seeding SQL runs on
	more   []*sqlstore.Store // one more per worker of a fleet, each with its own pool
	read   atomic.Int64      // bytes received from Postgres, on every connection
	woken  atomic.Int64      // notifications heard (storeOpts.notify)
}

// storeOpts are how a store is opened.
type storeOpts struct {
	sqliteDir string
	pool      int // Postgres connections per store, 0: 16
	// quiet: no notification is sent and none is heard, so a worker finds
	// what another process made due only at its next poll. notify: a worker
	// hears them (LISTEN/NOTIFY). Neither: they are sent, none is heard, the
	// store's own default.
	quiet, notify bool
}

func openStore(ctx context.Context, engineName string, pgs *pgServer, opts storeOpts) (*wfStore, error) {
	w := &wfStore{engine: engineName, pg: pgs, opts: opts}
	var err error
	switch engineName {
	case "postgres":
		if w.dbName, err = pgs.create(ctx, "wf"); err != nil {
			return nil, err
		}
	case "sqlite":
		if w.dir, err = os.MkdirTemp(opts.sqliteDir, "bench-wf-"); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("unknown engine %q", engineName)
	}
	if w.store, err = w.connect(); err != nil {
		return w, err
	}
	return w, w.store.Migrate(ctx)
}

// connect opens a store on the database with a pool of its own, as another
// process would.
func (w *wfStore) connect() (*sqlstore.Store, error) {
	var (
		db  *sql.DB
		err error
	)
	opts := []sqlstore.Option{sqlstore.WithTablePrefix(prefix)}
	if w.opts.quiet {
		opts = append(opts, sqlstore.WithoutNotify())
	}
	var dialect sqlb.Dialect = sqlite.Dialect{}
	if w.engine == "postgres" {
		dialect = pg.Dialect{}
		dsn, err := w.pg.dsn(w.dbName)
		if err != nil {
			return nil, err
		}
		cfg, err := pgx.ParseConfig(dsn)
		if err != nil {
			return nil, errors.New("the Postgres DSN does not parse")
		}
		dial := cfg.DialFunc
		cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
			c, err := dial(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return countedConn{Conn: c, n: &w.read}, nil
		}
		db = stdlib.OpenDB(*cfg)
		pool := w.opts.pool
		if pool == 0 {
			pool = defaultPool
		}
		db.SetMaxOpenConns(pool)
		db.SetMaxIdleConns(pool) // as sqlstore.Open asks
		if w.opts.notify {
			opts = append(opts, sqlstore.WithListener(countedListener{Notifier: pgnotify.New(db), n: &w.woken}))
		}
	} else {
		if db, err = sql.Open("sqlite", filepath.Join(w.dir, "runs.db")+"?_pragma=busy_timeout(20000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)"); err != nil {
			return nil, err
		}
	}
	s, err := sqlstore.Open(db, dialect, opts...)
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return s, nil
}

// defaultPool is a store's Postgres connections, the same River's pool gets.
const defaultPool = riverPool

// countedConn counts the bytes received on a connection.
type countedConn struct {
	net.Conn
	n *atomic.Int64
}

func (c countedConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	c.n.Add(int64(n))
	return n, err
}

// countedListener counts the notifications a worker hears, so a listener
// that does not listen is not measured as one that does.
type countedListener struct {
	*pgnotify.Notifier
	n *atomic.Int64
}

func (l countedListener) Listen(ctx context.Context, channel string, wake func()) error {
	return l.Notifier.Listen(ctx, channel, func() { l.n.Add(1); wake() })
}

func (w *wfStore) db() *sql.DB { return w.store.DB() }

func (w *wfStore) close(ctx context.Context) error {
	var err error
	for _, s := range append(w.more, w.store) {
		if s != nil {
			err = errors.Join(err, s.DB().Close())
		}
	}
	if w.dbName != "" {
		err = errors.Join(err, w.pg.drop(ctx, w.dbName))
	}
	if w.dir != "" {
		err = errors.Join(err, os.RemoveAll(w.dir))
	}
	return err
}

// engineLog receives the engine's own log lines (warnings such as a failed
// admission) when -engine-log names a file; nil discards them.
var engineLog io.Writer

// newEngine is the engine every measured worker runs: the defaults (poll 1 s,
// lease 30 s) and a node name.
func (w *wfStore) newEngine(opts ...engine.Option) *engine.Engine {
	return newEngine(w.store.Backend(), opts...)
}

func newEngine(be engine.Backend, opts ...engine.Option) *engine.Engine {
	base := []engine.Option{engine.Node("bench")}
	if engineLog != nil {
		base = append(base, engine.Log(engineLog))
	}
	return engine.New(be, append(base, opts...)...)
}

// worker runs a worker of slots slots serving flows until stop is called.
type worker struct {
	cancel context.CancelFunc
	done   chan error
}

// fleet is several workers on one database, each with an engine, a store and
// a pool of its own, as separate processes have; here they share this
// process, so a job can see what every other worker's jobs do.
type fleet struct {
	engs    []*engine.Engine
	backs   []*timed
	workers []*worker
}

func (w *wfStore) startFleet(ctx context.Context, n, slots int, opts []engine.Option, flows ...workflow.Definition) (*fleet, error) {
	f := &fleet{}
	for i := range n {
		s := w.store
		if i > 0 {
			var err error
			if s, err = w.connect(); err != nil {
				return f, err
			}
			w.more = append(w.more, s)
		}
		b := &timed{Backend: s.Backend()}
		eng := newEngine(b, append([]engine.Option{engine.Node("bench" + strconv.Itoa(i))}, opts...)...)
		wk, err := startWorker(ctx, eng, slots, flows...)
		if err != nil {
			return f, err
		}
		f.engs, f.backs, f.workers = append(f.engs, eng), append(f.backs, b), append(f.workers, wk)
	}
	return f, nil
}

func (f *fleet) stop() error {
	for _, w := range f.workers { // all at once: one that still runs would take what the others gave back
		w.cancel()
	}
	var err error
	for _, w := range f.workers {
		err = errors.Join(err, w.stop())
	}
	return err
}

func startWorker(ctx context.Context, eng *engine.Engine, slots int, flows ...workflow.Definition) (*worker, error) {
	w := eng.Worker(engine.Slots(slots))
	if err := w.Register(flows...); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	wk := &worker{cancel: cancel, done: make(chan error, 1)}
	go func() { wk.done <- w.Start(ctx) }()
	return wk, nil
}

func (w *worker) stop() error {
	w.cancel()
	select {
	case err := <-w.done:
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	case <-time.After(2 * time.Minute):
		return errors.New("the worker did not stop within 2 minutes")
	}
}

// jobFlow is the plain job: decode, record, return.
func jobFlow(name string, rec *recorder) workflow.Flow[msg, int] {
	return workflow.Define(name, func(_ workflow.Ctx, m msg) (int, error) {
		rec.handle(m)
		return 0, nil
	})
}

// callsFlow runs calls saved calls, then records.
func callsFlow(rec *recorder, calls int) workflow.Flow[msg, int] {
	return workflow.Define(flowCalls, func(ctx workflow.Ctx, m msg) (int, error) {
		sum := 0
		for i := range calls {
			v, err := workflow.Run(ctx, "c"+strconv.Itoa(i), func(context.Context) (int, error) { return i, nil })
			if err != nil {
				return 0, err
			}
			sum += v
		}
		rec.handle(m)
		return sum, nil
	})
}

// holdFlow parks on a signal while holding a slot of the shared key.
func holdFlow(entered func()) workflow.Flow[msg, int] {
	return workflow.Define(flowHold, func(ctx workflow.Ctx, _ msg) (int, error) {
		entered()
		return workflow.Wait(ctx, "w", goSignal)
	}, workflow.Accepts(goSignal)).LimitBy(limitMax, func(msg) string { return limitKey })
}

// limitedFlow is the plain job under the shared key.
func limitedFlow(rec *recorder) workflow.Flow[msg, int] {
	return jobFlow(flowLimited, rec).LimitBy(limitMax, func(msg) string { return limitKey })
}

// starter is the enqueue of a flow on a host.
func starter(fl workflow.Flow[msg, int], h workflow.Host) enqueueFunc {
	return func(ctx context.Context, m msg) error {
		_, err := fl.Start(ctx, h, m)
		return err
	}
}

// count reads one integer.
func (w *wfStore) count(ctx context.Context, q string, args ...any) (int, error) {
	var n int
	err := w.db().QueryRowContext(ctx, q, args...).Scan(&n)
	return n, err
}

// waitParked waits until n runs of a flow wait for a signal.
func (w *wfStore) waitParked(ctx context.Context, flow string, n int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		got, err := w.count(ctx, "SELECT count(*) FROM "+prefix+"runs WHERE flow = "+w.mark(1)+" AND status = 'waiting'", flow)
		if err != nil {
			return err
		}
		if got >= n {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%d of %d runs of %s parked within %s", got, n, flow, timeout)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// mark is the dialect's placeholder n (1-based).
func (w *wfStore) mark(n int) string {
	if w.engine == "postgres" {
		return "$" + strconv.Itoa(n)
	}
	return "?"
}

// analyze refreshes the planner's statistics of the store's tables, so an
// empty table and a seeded one are planned from current numbers.
func (w *wfStore) analyze(ctx context.Context) error {
	_, err := w.db().ExecContext(ctx, "ANALYZE")
	return err
}

// engineStartOnly is a producer engine's options: it starts runs and never
// works them.
func engineStartOnly() []engine.Option { return []engine.Option{engine.StartOnly()} }
