package sqlitetest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite" // the driver, registered as "sqlite"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/recordertest"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
)

// open is a fresh SQLite file with the store's tables.
func open(t *testing.T, opts ...sqlrecorder.Option) (*sqlrecorder.Store, *sql.DB) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "history.db")
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_txlock=immediate")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	s, err := sqlrecorder.New(db, sqlrecorder.SQLite, opts...)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	return s, db
}

func TestStoreSuite(t *testing.T) {
	recordertest.StoreSuite(t, func(t *testing.T) recorder.Store { s, _ := open(t); return s })
}

func TestStoreSuiteArchiveTable(t *testing.T) {
	recordertest.StoreSuite(t, func(t *testing.T) recorder.Store { s, _ := open(t, sqlrecorder.WithArchiveTable()); return s })
}

func TestMigrateTwice(t *testing.T) {
	s, _ := open(t, sqlrecorder.WithPrefix("hist_"))
	if err := s.Migrate(context.Background()); err != nil {
		t.Fatalf("a second Migrate: %v", err)
	}
}

func TestNewRefuses(t *testing.T) {
	_, db := open(t)
	for i, f := range []func() error{
		func() error { _, err := sqlrecorder.New(nil, sqlrecorder.SQLite); return err },
		func() error { _, err := sqlrecorder.New(db, sqlrecorder.Dialect{}); return err },
		func() error {
			_, err := sqlrecorder.New(db, sqlrecorder.SQLite, sqlrecorder.WithPrefix("x; DROP"))
			return err
		},
		func() error {
			_, err := sqlrecorder.New(db, sqlrecorder.SQLite, sqlrecorder.WithRetries(-1))
			return err
		},
	} {
		if err := f(); !errors.Is(err, workflow.ErrMisuse) {
			t.Fatalf("case %d: %v", i, err)
		}
	}
}

// Writers on several connections that all create one run, and its calls,
// end with one row each, merged.
func TestConcurrentWriters(t *testing.T) {
	s, _ := open(t)
	ctx := context.Background()
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var wg sync.WaitGroup
	errs := make(chan error, 40)
	for i := range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			at := t0.Add(time.Duration(i) * time.Second)
			errs <- s.PutRun(ctx, recorder.Run{ID: "r1", Flow: "f", Status: workflow.StatusRunning, At: at,
				Labels: map[string]string{"n": fmt.Sprint(i)}})
			errs <- s.PutCalls(ctx, "r1", []recorder.Call{{Instance: "i", Attempt: 1, Key: "a#0", Status: journal.StatusRunning, At: at}})
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	r, err := s.Run(ctx, "r1")
	if err != nil {
		t.Fatal(err)
	}
	if !r.At.Equal(t0.Add(19*time.Second)) || len(r.Calls) != 1 || len(r.Labels) != 1 || !r.Calls[0].At.Equal(t0.Add(19*time.Second)) {
		t.Fatalf("run %+v", r)
	}
	p, err := s.Runs(ctx, recorder.Query{Labels: r.Labels})
	if err != nil || len(p.Runs) != 1 {
		t.Fatalf("label query %+v %v", p, err)
	}
}

// The archive table takes each deleted run in the delete's transaction.
func TestArchiveTable(t *testing.T) {
	s, _ := open(t, sqlrecorder.WithArchiveTable())
	ctx := context.Background()
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := s.PutRun(ctx, recorder.Run{ID: "r1", Flow: "f", Status: workflow.StatusDone, At: t0, Ended: t0}); err != nil {
		t.Fatal(err)
	}
	if err := s.PutCalls(ctx, "r1", []recorder.Call{{Instance: "i", Attempt: 1, Key: "a#0", Status: journal.StatusDone, At: t0}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Archived(ctx, "r1"); !errors.Is(err, workflow.ErrNotFound) {
		t.Fatalf("archived before a prune: %v", err)
	}
	res, err := s.Prune(ctx, t0.Add(48*time.Hour), recorder.Retention{Rule: recorder.Rule{Runs: time.Hour}})
	if err != nil || res.Deleted != 1 {
		t.Fatalf("prune %+v %v", res, err)
	}
	a, err := s.Archived(ctx, "r1")
	if err != nil {
		t.Fatal(err)
	}
	if a.ID != "r1" || a.Status != workflow.StatusDone || len(a.Calls) != 1 {
		t.Fatalf("archived %+v", a)
	}
}

type in struct{ N int }

var flow = workflow.Define("sqlrec", func(ctx workflow.Ctx, v in) (int, error) {
	n, err := workflow.Run(ctx, "double", func(context.Context) (int, error) { return v.N * 2, nil })
	if err != nil {
		return 0, err
	}
	return n, workflow.Event(ctx, "said", "doubled")
})

// The recorder and the reconciler on the memory engine keep the history in
// SQLite: the observer's copy and the reconciler's land on one row.
func TestRecorderOnSQLite(t *testing.T) {
	s, _ := open(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	rec, err := recorder.New(s, recorder.Clock(c), recorder.Outputs(1<<10))
	if err != nil {
		t.Fatal(err)
	}
	eng := engine.New(memory.New(memory.WithClock(c)), engine.Clock(c), engine.Observe(rec.Observer()))
	w := eng.Worker()
	if err := w.Register(flow); err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _ = w.Start(runCtx) }()
	go func() { defer wg.Done(); _ = rec.Run(runCtx) }()
	defer func() { stop(); wg.Wait() }()

	h, err := flow.Start(ctx, eng, in{N: 21})
	if err != nil {
		t.Fatal(err)
	}
	if err := idle(ctx, eng); err != nil {
		t.Fatal(err)
	}
	if err := rec.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	src, err := recorder.FromEngine(eng)
	if err != nil {
		t.Fatal(err)
	}
	rc, err := rec.Reconciler(src)
	if err != nil {
		t.Fatal(err)
	}
	if rep, err := rc.Once(ctx); err != nil || rep.Copied != 1 {
		t.Fatalf("reconcile %+v %v", rep, err)
	}
	r, err := s.Run(ctx, h.Ref().ID)
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != workflow.StatusDone || string(r.Output) != "42" || len(r.Calls) != 2 || r.Synced == "" || r.Created.IsZero() {
		t.Fatalf("run %+v", r)
	}
	if rep, err := rc.Once(ctx); err != nil || rep.Copied != 0 {
		t.Fatalf("second reconcile %+v %v", rep, err)
	}
}

// Without SQLite's immediate locking, writers that race on one run collide
// (one loses its write lock and gets SQLITE_BUSY); the store's retries run
// the losing transaction again, so every write lands.
func TestRetriesRecoverConflicts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "history.db")
	db, err := sql.Open("sqlite", path+"?_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	s, err := sqlrecorder.New(db, sqlrecorder.SQLite, sqlrecorder.WithRetries(200))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for i := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- s.PutCalls(ctx, "r1", []recorder.Call{{Instance: "i", Attempt: 1, Key: fmt.Sprintf("a#%d", i), Status: journal.StatusDone, At: t0}})
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := s.PutRun(ctx, recorder.Run{ID: "r1", Flow: "f", At: t0}); err != nil {
		t.Fatal(err)
	}
	if r, err := s.Run(ctx, "r1"); err != nil || len(r.Calls) != 16 {
		t.Fatalf("calls %d %v", len(r.Calls), err)
	}
}

// idle waits until the engine is idle. Worker.Idle needs two loop steps after
// it is called but wakes the loop once, so a worker already waiting in its
// select can run one step and then sleep on the fake clock for good; a second,
// short Idle call now and then wakes the loop again until the first returns.
func idle(ctx context.Context, eng *engine.Engine) error {
	done := make(chan error, 1)
	go func() { done <- eng.Idle(ctx) }()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case err := <-done:
			return err
		case <-tick.C:
			poke, cancel := context.WithTimeout(ctx, time.Millisecond)
			_ = eng.Idle(poke)
			cancel()
		}
	}
}
