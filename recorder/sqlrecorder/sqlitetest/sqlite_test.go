package sqlitetest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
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
		func() error {
			_, err := sqlrecorder.New(db, sqlrecorder.SQLite, sqlrecorder.WithWriteTimeout(-1))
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
			errs <- s.PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: "r1", Flow: "f", Status: workflow.StatusRunning, At: at,
				Labels: map[string]string{"n": fmt.Sprint(i)}}})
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
	if err := s.PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: "r1", Flow: "f", Status: workflow.StatusDone, At: t0, Ended: t0}}); err != nil {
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
	rec, err := recorder.New(s, recorder.WithClock(c), recorder.WithOutputs(1<<10))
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
	if err := s.PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: "r1", Flow: "f", At: t0}}); err != nil {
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

// The longest names the engine allows (a 128-byte flow name and call ids, a
// 255-byte run key) land, and the longest labels, and labels that differ only in
// case, are found exactly.
func TestLongestKeys(t *testing.T) {
	s, _ := open(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	long := func(c string, n int) string { return strings.Repeat(c, n) }
	fl := workflow.Define(long("f", 128), func(ctx workflow.Ctx, v in) (int, error) {
		n, err := workflow.Run(ctx, long("r", 128), func(context.Context) (int, error) { return v.N, nil })
		if err != nil {
			return 0, err
		}
		return n, workflow.Event(ctx, long("e", 128), "said")
	})
	c := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	rec, err := recorder.New(s, recorder.WithClock(c))
	if err != nil {
		t.Fatal(err)
	}
	eng := engine.New(memory.New(memory.WithClock(c)), engine.Clock(c), engine.Observe(rec.Observer()))
	w := eng.Worker()
	if err := w.Register(fl); err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _ = w.Start(runCtx) }()
	go func() { defer wg.Done(); _ = rec.Run(runCtx) }()
	defer func() { stop(); wg.Wait() }()
	labels := map[string]string{"Tenant": long("v", 1000), "tenant": "lower"}
	h, err := fl.Start(ctx, eng, in{N: 1}, workflow.Key(long("k", 255)), workflow.Labels(labels))
	if err != nil {
		t.Fatal(err)
	}
	if err := idle(ctx, eng); err != nil {
		t.Fatal(err)
	}
	if err := rec.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if st := rec.Stats(); st.Failed != 0 {
		t.Fatalf("writes failed: %+v", st)
	}
	src, err := recorder.FromEngine(eng)
	if err != nil {
		t.Fatal(err)
	}
	rc, err := rec.Reconciler(src)
	if err != nil {
		t.Fatal(err)
	}
	if rep, err := rc.Once(ctx); err != nil || rep.Copied != 1 || rep.Failed != 0 {
		t.Fatalf("reconcile %+v %v", rep, err)
	}
	r, err := s.Run(ctx, h.Ref().ID)
	if err != nil {
		t.Fatal(err)
	}
	longest := 0
	for _, c := range r.Calls {
		longest = max(longest, len(c.Key), len(c.Instance))
	}
	if len(r.Calls) != 2 || longest > sqlrecorder.KeyLimit || len(r.Flow) != 128 {
		t.Fatalf("calls %d, longest key %d, flow %d", len(r.Calls), longest, len(r.Flow))
	}
	for k, v := range labels {
		p, err := s.Runs(ctx, recorder.Query{Labels: map[string]string{k: v}})
		if err != nil || len(p.Runs) != 1 {
			t.Fatalf("label %q: %d runs, %v", k, len(p.Runs), err)
		}
	}
	if p, err := s.Runs(ctx, recorder.Query{Labels: map[string]string{"TENANT": "lower"}}); err != nil || len(p.Runs) != 0 {
		t.Fatalf("a label matched in another case: %d runs, %v", len(p.Runs), err)
	}
}

// An id the engine makes that is past KeyLimit, or is not UTF-8 text, is
// refused; free text
// with a NUL byte or invalid UTF-8 is stored cleaned.
func TestKeysRefusedTextCleaned(t *testing.T) {
	s, _ := open(t)
	ctx := context.Background()
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i, w := range []recorder.Run{
		{ID: workflow.RunID(strings.Repeat("x", sqlrecorder.KeyLimit+1)), Status: workflow.StatusRunning, At: at},
		{ID: "r\x00", Status: workflow.StatusRunning, At: at},
		{ID: "r1", Instance: "\xff", Status: workflow.StatusRunning, At: at},
	} {
		if err := s.PutRun(ctx, recorder.RunWrite{Run: w}); !errors.Is(err, workflow.ErrMisuse) {
			t.Fatalf("run %d: %v", i, err)
		}
	}
	if err := s.PutCalls(ctx, "r1", []recorder.Call{{Instance: strings.Repeat("i", sqlrecorder.KeyLimit+1), Key: "k", At: at}}); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("call instance: %v", err)
	}
	if err := s.PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: "r1", Flow: "f", Status: workflow.StatusFailed, At: at,
		Err: &recorder.Error{Msg: "bad\x00byte \xff", Code: "c"}}}); err != nil {
		t.Fatal(err)
	}
	r, err := s.Run(ctx, "r1")
	if err != nil {
		t.Fatal(err)
	}
	if r.Err == nil || r.Err.Msg != "bad\uFFFDbyte \uFFFD" {
		t.Fatalf("error text %+v", r.Err)
	}
}

// A runs table made before the copied column existed gets it from Migrate,
// and writes work again.
func TestMigrateUpgradesOldTables(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s, db := open(t)
	if _, err := db.Exec("ALTER TABLE recorder_runs DROP COLUMN copied"); err != nil {
		t.Fatal(err)
	}
	w := recorder.RunWrite{Kind: recorder.FromCopy, Wrote: t0, Run: recorder.Run{ID: "r1", Status: workflow.StatusDone, At: t0, Copied: t0}}
	if err := s.PutRun(ctx, w); err == nil {
		t.Fatal("a write to the old table did not fail")
	}
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.PutRun(ctx, w); err != nil {
		t.Fatal(err)
	}
	if r, err := s.Run(ctx, "r1"); err != nil || !r.Copied.Equal(t0) {
		t.Fatalf("after the upgrade %+v %v", r, err)
	}
}
