package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/ubgo/sqlb/pg"
	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore"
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
	dbName string
	dir    string
	store  *sqlstore.Store
}

func openStore(ctx context.Context, engineName string, pgs *pgServer, sqliteDir string) (*wfStore, error) {
	w := &wfStore{engine: engineName, pg: pgs}
	var (
		db  *sql.DB
		err error
		s   *sqlstore.Store
	)
	switch engineName {
	case "postgres":
		if w.dbName, err = pgs.create(ctx, "wf"); err != nil {
			return nil, err
		}
		dsn, derr := pgs.dsn(w.dbName)
		if derr != nil {
			return w, derr
		}
		if db, err = sql.Open("pgx", dsn); err != nil {
			return w, errors.New("open the bench database failed")
		}
		db.SetMaxOpenConns(16)
		db.SetMaxIdleConns(16) // as sqlstore.Open asks
		s, err = sqlstore.Open(db, pg.Dialect{}, sqlstore.WithTablePrefix(prefix))
	case "sqlite":
		if w.dir, err = os.MkdirTemp(sqliteDir, "bench-wf-"); err != nil {
			return nil, err
		}
		path := filepath.Join(w.dir, "runs.db")
		if db, err = sql.Open("sqlite", path+"?_pragma=busy_timeout(20000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)"); err != nil {
			return w, err
		}
		s, err = sqlstore.Open(db, sqlite.Dialect{}, sqlstore.WithTablePrefix(prefix))
	default:
		return nil, fmt.Errorf("unknown engine %q", engineName)
	}
	if err == nil {
		err = s.Migrate(ctx)
	}
	if err != nil {
		_ = db.Close()
		return w, err
	}
	w.store = s
	return w, nil
}

func (w *wfStore) db() *sql.DB { return w.store.DB() }

func (w *wfStore) close(ctx context.Context) error {
	var err error
	if w.store != nil {
		err = w.store.DB().Close()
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
	base := []engine.Option{engine.Node("bench")}
	if engineLog != nil {
		base = append(base, engine.Log(engineLog))
	}
	return engine.New(w.store.Backend(), append(base, opts...)...)
}

// worker runs a worker of slots slots serving flows until stop is called.
type worker struct {
	cancel context.CancelFunc
	done   chan error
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
