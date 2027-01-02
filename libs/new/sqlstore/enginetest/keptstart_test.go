package enginetest_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// The queue, the priority, the labels and the key of a run are those of its start for good,
// also when Define or Spawn names another queue by now: after a move to another version,
// in the next generation, after a reset, and when its parent starts it again. A new run
// has what the code says now.
func TestWhatTheStartFixesStays(t *testing.T) {
	goOn := workflow.NewSignal[string]("go")
	work := func(ctx workflow.Ctx, left int) (int, error) {
		if _, err := workflow.Wait(ctx, "go", goOn); err != nil {
			return 0, err
		}
		if left > 0 {
			return 0, workflow.Ref[int, int]("kept").ContinueAsNew(ctx, left-1)
		}
		return workflow.Info(ctx).Version, nil
	}
	one := workflow.Define("kept", work, workflow.Accepts(goOn), workflow.Queue("first"))
	two := workflow.Define("kept", work, workflow.Accepts(goOn), workflow.Queue("second"), workflow.Version(2))
	check := func(t *testing.T, be backend.Backend) {
		ctx := limited(t, time.Minute)
		eng := engine.New(be, engine.Poll(20*time.Millisecond))
		w := eng.Worker(engine.Queues("first", "named")) // and not the second
		if err := w.Register(one, two); err != nil {
			t.Fatal(err)
		}
		runWorker(t, ctx, w)
		labels := map[string]string{"shop": "north"}
		named, err := one.Start(ctx, eng, 1, workflow.Key("named"), workflow.KeepKey(), workflow.Queue("named"), workflow.Priority(3), workflow.Labels(labels))
		if err != nil {
			t.Fatal(err)
		}
		plain, err := one.Start(ctx, eng, 1, workflow.Key("plain"), workflow.KeepKey())
		if err != nil {
			t.Fatal(err)
		}
		same := func(when string, generation, attempt int) {
			t.Helper()
			for ref, want := range map[workflow.RunRef]backend.RunRow{
				named.Ref(): {Key: "named", Queue: "named", Priority: 3, Labels: labels},
				plain.Ref(): {Key: "plain", Queue: "first"},
			} {
				row, err := eng.Get(ctx, ref)
				if err != nil {
					t.Fatal(err)
				}
				if row.Generation != generation || row.Attempt != attempt {
					t.Fatalf("%s: %s is in generation %d and attempt %d, want %d and %d", when, want.Key, row.Generation, row.Attempt, generation, attempt)
				}
				if row.Key != want.Key || row.Queue != want.Queue || row.Priority != want.Priority || !maps.Equal(row.Labels, want.Labels) {
					t.Errorf("%s: %s is now %q in queue %q with priority %d and %v", when, want.Key, row.Key, row.Queue, row.Priority, row.Labels)
				}
			}
		}
		both := func(do func(ref workflow.RunRef) error) {
			t.Helper()
			for _, ref := range []workflow.RunRef{named.Ref(), plain.Ref()} {
				if err := do(ref); err != nil {
					t.Fatal(err)
				}
			}
			if err := eng.Idle(ctx); err != nil {
				t.Fatal(err)
			}
		}
		send := func(ref workflow.RunRef) error { return workflow.Send(ctx, eng, ref, goOn, "now") }
		if err := eng.Idle(ctx); err != nil {
			t.Fatal(err)
		}
		same("started", 1, 1)
		both(func(ref workflow.RunRef) error { return eng.Move(ctx, ref, 2) })
		same("moved to version 2", 1, 1)
		both(send)
		same("gone on as new", 2, 1)
		both(send)
		both(func(ref workflow.RunRef) error {
			return eng.Reset(ctx, ref, journal.ResetRequest{From: journal.FromStart, DropSignals: true})
		})
		same("reset", 2, 2)
		both(send)
		for _, h := range []workflow.Handle[int]{named, plain} {
			if v, err := h.Result(ctx); err != nil || v != 2 {
				t.Errorf("version %d, %v; want 2", v, err)
			}
		}
		later, err := two.Start(ctx, eng, 0)
		if err != nil {
			t.Fatal(err)
		}
		if row, err := eng.Get(ctx, later.Ref()); err != nil || row.Queue != "second" {
			t.Errorf("a new run is in queue %q, %v; want the second", row.Queue, err)
		}
	}
	t.Run("memory", func(t *testing.T) { check(t, memory.New()) })
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) { check(t, e.Open(t, e.Loc(t)).Backend()) })
}

// A child that is started again by a reset of its parent stays in the queue of its first
// start, though the code names another one by now. A child with another input is a new run,
// and goes where the code says.
func TestAChildStartedAgainKeepsItsQueue(t *testing.T) {
	check := func(t *testing.T, be backend.Backend) {
		ctx := limited(t, time.Minute)
		queue, inputs := "first", []string{"a"}
		child := workflow.Define("child", func(_ workflow.Ctx, in string) (string, error) { return in, nil })
		parent := workflow.Define("parent", func(ctx workflow.Ctx, _ string) (int, error) {
			g, err := workflow.Spawn(ctx, "each", child, inputs, workflow.Queue(queue))
			if err != nil {
				return 0, err
			}
			all, err := workflow.Wait(ctx, "all", g.Done())
			return all.Succeeded, err
		})
		eng := engine.New(be, engine.Poll(20*time.Millisecond))
		begin := func() (stop func()) { // what the code says changes only while no worker runs
			t.Helper()
			w := eng.Worker(engine.Queues("", "first", "second"))
			if err := w.Register(parent, child); err != nil {
				t.Fatal(err)
			}
			ended := make(chan error, 1)
			go func() { ended <- w.Start(ctx) }()
			return func() {
				t.Helper()
				if err := errors.Join(w.Drain(ctx), <-ended); err != nil {
					t.Fatal(err)
				}
			}
		}
		stop := begin()
		h, err := parent.Start(ctx, eng, "")
		if err != nil {
			t.Fatal(err)
		}
		if n, err := h.Result(ctx); err != nil || n != 1 {
			t.Fatalf("%d, %v", n, err)
		}
		stop()
		queue, inputs = "second", []string{"a", "b"}
		if err := eng.Reset(ctx, h.Ref(), journal.ResetRequest{From: journal.FromStart}); err != nil {
			t.Fatal(err)
		}
		stop = begin()
		if n, err := h.Result(ctx); err != nil || n != 2 {
			t.Fatalf("%d, %v", n, err)
		}
		stop()
		view, err := history.Read(ctx, be, h.Ref())
		if err != nil {
			t.Fatal(err)
		}
		in := map[string]int{} // by the queue and the attempt
		for _, c := range view.Children {
			row, err := eng.Get(ctx, workflow.RunRef{ID: c.Run})
			if err != nil {
				t.Fatal(err)
			}
			in[row.Queue] = row.Attempt
		}
		if want := map[string]int{"first": 2, "second": 1}; !maps.Equal(in, want) {
			t.Errorf("the children by queue and attempt: %v, want %v", in, want)
		}
	}
	t.Run("memory", func(t *testing.T) { check(t, memory.New()) })
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) { check(t, e.Open(t, e.Loc(t)).Backend()) })
}

// A Run may start a run on Engine.Tx: the row of the app and the run are there together or
// not at all. When the answer of the commit is lost, the next try finds both: with a Key it
// gets ErrExists, without one the run of the first time and no error.
func TestARunStartsARunInATransaction(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := limited(t, time.Minute)
		loc := e.Loc(t)
		s := e.Open(t, loc)
		db, rows := s.DB(), e.Table(loc, "app_sleepers")
		if _, err := db.ExecContext(ctx, "CREATE TABLE "+rows+" (study INTEGER PRIMARY KEY, run TEXT)"); err != nil {
			t.Fatal(err)
		}
		eng := engine.New(s.Backend(), engine.Poll(20*time.Millisecond))
		kid := workflow.Define("sleeper", func(_ workflow.Ctx, in int) (int, error) { return in, nil })
		const studies = 6 // at one time, each with a transaction of its own beside the worker's writes
		var found atomic.Int32
		var tries [studies]atomic.Int32 // out of the body: a try after a wait may be in a new pass
		one := func(ctx context.Context, in int, try int32) (run workflow.RunID, err error) {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				return "", err
			}
			defer func() { _ = tx.Rollback() }() // nothing after a commit
			// It writes before it reads: see the doc of sqlstore for SQLite.
			if _, err := tx.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (study, run) VALUES (%d, '') ON CONFLICT DO NOTHING", rows, in)); err != nil {
				return "", err
			}
			var before workflow.RunID // of a try that came as far as the commit
			if err := tx.QueryRowContext(ctx, fmt.Sprintf("SELECT run FROM %s WHERE study = %d", rows, in)).Scan(&before); err != nil {
				return "", err
			}
			var opts []workflow.StartOption
			if in%2 == 0 {
				opts = append(opts, workflow.Key(fmt.Sprintf("sleeper-%d", in)), workflow.KeepKey())
			}
			h, err := kid.Start(ctx, eng.Tx(tx), in, opts...)
			if before != "" {
				if h.Ref().ID != before || errors.Is(err, workflow.ErrExists) != (len(opts) > 0) {
					t.Errorf("study %d started again: run %s, %v; the first was %s", in, h.Ref().ID, err, before)
				}
				found.Add(1)
				return before, nil
			}
			if err != nil {
				return "", err
			}
			if _, err := tx.ExecContext(ctx, fmt.Sprintf("UPDATE %s SET run = '%s' WHERE study = %d", rows, h.Ref().ID, in)); err != nil {
				return "", err
			}
			if try == 1 {
				return "", errors.New("the process ends before the commit")
			}
			if err := tx.Commit(); err != nil {
				return "", err
			}
			if try == 2 {
				return "", errors.New("the answer of the commit is lost")
			}
			return h.Ref().ID, nil
		}
		study := workflow.Define("study", func(ctx workflow.Ctx, in int) (workflow.RunID, error) {
			return workflow.Run(ctx, "seat", func(ctx context.Context) (workflow.RunID, error) {
				return one(ctx, in, tries[in].Add(1))
			}, workflow.Retry(workflow.RetryPolicy{Attempts: 4, Initial: time.Millisecond}))
		})
		w := eng.Worker()
		if err := w.Register(study, kid); err != nil {
			t.Fatal(err)
		}
		runWorker(t, ctx, w)
		var all []workflow.Handle[workflow.RunID]
		for i := range studies {
			h, err := study.Start(ctx, eng, i)
			if err != nil {
				t.Fatal(err)
			}
			all = append(all, h)
		}
		for i, h := range all {
			id, err := h.Result(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if out, err := kid.Attach(eng, workflow.RunRef{ID: id}).Result(ctx); err != nil || out != i {
				t.Errorf("the sleeper of study %d: %d, %v", i, out, err)
			}
		}
		page, err := eng.Query(ctx, backend.RunQuery{Flow: "sleeper", Limit: 100})
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range page.Runs {
			var n int
			if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+rows+" WHERE run = '"+string(r.ID)+"'").Scan(&n); err != nil || n != 1 {
				t.Errorf("run %s has %d rows of the app, %v", r.ID, n, err)
			}
		}
		if len(page.Runs) != studies || found.Load() != studies {
			t.Errorf("%d sleepers, and %d found again; want %d of each", len(page.Runs), found.Load(), studies)
		}
	})
}

// TestAStartRolledBackIsMadeAgainInTheSameTry: an action whose transaction is rolled back
// begins a new one and starts again. The process dies after the commit, and the next try
// finds that run: one parcel, one run.
func TestAStartRolledBackIsMadeAgainInTheSameTry(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := limited(t, time.Minute)
		s := e.Open(t, e.Loc(t))
		eng := engine.New(s.Backend(), engine.Poll(20*time.Millisecond))
		parcel := workflow.Define("parcel", func(_ workflow.Ctx, in int) (int, error) { return in, nil })
		start := func(ctx context.Context, commit bool) (workflow.RunID, error) {
			tx, err := s.DB().BeginTx(ctx, nil)
			if err != nil {
				return "", err
			}
			defer func() { _ = tx.Rollback() }() // nothing after a commit
			h, err := parcel.Start(ctx, eng.Tx(tx), 1)
			if err != nil || !commit {
				return "", err
			}
			return h.Ref().ID, tx.Commit()
		}
		var tries atomic.Int32
		ship := workflow.Define("ship", func(ctx workflow.Ctx, _ int) (workflow.RunID, error) {
			return workflow.Run(ctx, "ship", func(ctx context.Context) (workflow.RunID, error) {
				first := tries.Add(1) == 1
				if first {
					if _, err := start(ctx, false); err != nil {
						return "", err
					}
				}
				id, err := start(ctx, true)
				if err == nil && first {
					err = errors.New("the process ends after the commit")
				}
				return id, err
			}, workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Millisecond}))
		})
		w := eng.Worker()
		if err := w.Register(ship, parcel); err != nil {
			t.Fatal(err)
		}
		runWorker(t, ctx, w)
		h, err := ship.Start(ctx, eng, 1)
		if err != nil {
			t.Fatal(err)
		}
		id, err := h.Result(ctx)
		if err != nil || tries.Load() != 2 {
			t.Fatalf("setting: the action ends done at its second try: %v after %d", err, tries.Load())
		}
		page, err := eng.Query(ctx, backend.RunQuery{Flow: "parcel", Limit: 100})
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Runs) != 1 || page.Runs[0].ID != id {
			t.Errorf("one parcel was asked for, and there are %d runs; the action has %s", len(page.Runs), id)
		}
	})
}
