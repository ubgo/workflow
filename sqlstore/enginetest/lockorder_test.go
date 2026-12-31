package enginetest_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/ubgo/sqlb/pg"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestCancelAndChildEndsTakeOneLockOrder (design 6.5, "One lock order"): a cancel of a parent whose children end at the
// same moment locks the tree bottom-up, as each child's end does, so on
// Postgres the two never wait on each other in opposite orders. Before the
// order, the cancel held the parent and the group row (from a queued
// child it ended) and waited on a running child, while that child's end
// held the child and waited on the group row: Postgres broke the cycle by
// aborting one, and the write ran again. The test counts the database's
// deadlocks across rounds of a cancel racing twenty child ends.
func TestCancelAndChildEndsTakeOneLockOrder(t *testing.T) {
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
	const (
		rounds = 12
		kids   = 40
		slots  = 24
	)
	e := enginetest.Postgres(dsn)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	loc := e.Loc(t)
	s := e.Open(t, loc)
	db := s.DB()

	var (
		gate    atomic.Pointer[chan struct{}]
		started atomic.Int64
		told    bell
	)
	kid := workflow.Define("lo-kid", func(ctx workflow.Ctx, i int) (int, error) {
		started.Add(1)
		told.ring()
		<-*gate.Load()
		return i, nil
	})
	parent := workflow.Define("lo-parent", func(ctx workflow.Ctx, n int) (int, error) {
		ins := make([]int, n)
		for i := range ins {
			ins[i] = i
		}
		g, err := workflow.Spawn(ctx, "kids", kid, ins)
		if err != nil {
			return 0, err
		}
		if _, err := workflow.Wait(ctx, "all", g.Done()); err != nil {
			return 0, err
		}
		return n, nil
	})
	eng := engine.New(s.Backend(), engine.Poll(10*time.Millisecond))
	w := eng.Worker(engine.Slots(slots))
	if err := w.Register(parent, kid); err != nil {
		t.Fatal(err)
	}
	runWorker(t, ctx, w)

	before := enginetest.Deadlocks()

	for r := 0; r < rounds; r++ {
		g := make(chan struct{})
		gate.Store(&g)
		started.Store(0)
		h, err := parent.Start(ctx, eng, kids)
		if err != nil {
			t.Fatal(err)
		}
		// most slots run a child; the rest of the children are queued
		told.until(t, ctx, "the children to start", func() bool { return started.Load() >= slots-2 })
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); close(g) }()
		go func() {
			defer wg.Done()
			if err := h.Cancel(ctx); err != nil {
				t.Errorf("round %d: cancel: %v", r, err)
			}
		}()
		wg.Wait()
		until(t, ctx, "the parent to end", func() bool {
			info, err := h.Info(ctx)
			return err == nil && (info.Status == workflow.StatusCancelled || info.Status == workflow.StatusDone)
		})
	}
	until(t, ctx, "every child to end: cancelled, or done when its end came first", func() bool {
		var live int
		err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+runsTable(e, loc)+" WHERE flow = 'lo-kid' AND status NOT IN ('done', 'cancelled')").Scan(&live)
		return err == nil && live == 0
	})
	if got := enginetest.Deadlocks() - before; got != 0 {
		t.Fatalf("%d deadlocks in %d rounds of a cancel racing %d child ends: the writes do not take one lock order", got, rounds, kids)
	}
}

// TestResetLocksBelowARunningChild (Postgres; design 6.5): a running child is
// locked before the run being reset. An ended run below it is only read, so the
// reset does not wait for the write that holds it.
func TestResetLocksBelowARunningChild(t *testing.T) {
	e := pgOnly(t)
	r := newDeadRig(t, e)
	p := r.running(nil)
	putChildCall(t, r.ctx, r.be, p, "c#0", journal.KindCall)
	kid := childRun(p, "c#0", "kid", 0, 0)
	if _, err := r.be.Create(r.ctx, kid); err != nil {
		t.Fatal(err)
	}
	k := claimID(t, r.ctx, r.be, kid.ID)[kid.ID]
	putChildCall(t, r.ctx, r.be, k, "g#0", journal.KindCall)
	low := childRun(k, "g#0", "low", 0, 0)
	if _, err := r.be.Create(r.ctx, low); err != nil {
		t.Fatal(err)
	}
	l := claimID(t, r.ctx, r.be, low.ID)[low.ID]
	s := doneSettle
	s.Run = low.ID
	if _, err := r.be.Settle(r.ctx, l.Lease, s); err != nil {
		t.Fatal(err)
	}
	if _, err := r.be.Settle(r.ctx, p.Lease, journal.Settlement{Run: p.Row.ID, Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}}); err != nil {
		t.Fatal(err)
	}
	lease, err := r.be.AcquireForOperator(r.ctx, p.Row.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer holdRow(t, r.s.DB(), r.loc+"runs", low.ID)()
	release := holdRow(t, r.s.DB(), r.loc+"runs", kid.ID)
	defer release()
	ctx, cancel := context.WithTimeout(r.ctx, 30*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := r.be.Reset(ctx, p.Row.ID, lease, journal.ResetRequest{From: journal.FromStart, Now: r.clk.Now()})
		done <- err
	}()
	r.blocked(1) // at the running child
	root := heldRow(t, r.s.DB(), r.loc+"runs", p.Row.ID)
	release()
	if err := <-done; err != nil {
		t.Errorf("with only the ended grandchild in other hands: %v", err)
	}
	if root {
		t.Error("the reset waits for the running child with the root locked")
	}
}

// TestAdmitLocksTheSubtreeFirst (Postgres; design 6.5): a refused admission of a
// run asked to cancel ends it, and its children are locked before it.
func TestAdmitLocksTheSubtreeFirst(t *testing.T) {
	e := pgOnly(t)
	r := newDeadRig(t, e)
	if err := r.be.SetLimit(r.ctx, "lim", backend.MaxRuns(0)); err != nil {
		t.Fatal(err)
	}
	p := r.running(nil)
	putChildCall(t, r.ctx, r.be, p, "c#0", journal.KindCall)
	kid := childRun(p, "c#0", "kid", 0, 0)
	if _, err := r.be.Create(r.ctx, kid); err != nil {
		t.Fatal(err)
	}
	if _, err := r.be.Cancel(r.ctx, p.Row.ID); err != nil {
		t.Fatal(err)
	}
	release := holdRow(t, r.s.DB(), r.loc+"runs", kid.ID)
	done := make(chan error, 1)
	go func() {
		_, _, err := r.be.Admit(r.ctx, backend.Admission{Run: p.Row.ID, Lease: p.Lease, Keys: []journal.LimitKey{{Key: "lim", Max: 1}}})
		done <- err
	}()
	r.blocked(1)
	root := heldRow(t, r.s.DB(), r.loc+"runs", p.Row.ID)
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if root {
		t.Errorf("Admit waits for the child with the run locked")
	}
}

// before runs fn just before the first query that has part in it and arg among
// its arguments, or before every such query.
type before struct {
	part, arg string
	fn        func()
	every     bool
	once      sync.Once
}

func (b *before) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	if b.fn != nil && strings.Contains(d.SQL, b.part) && slices.Contains(d.Args, any(b.arg)) {
		if b.every {
			b.fn()
		} else {
			b.once.Do(b.fn)
		}
	}
	return ctx
}

func (*before) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// traced is the rig's store again, on connections of its own that tr watches.
func (r *deadRig) traced(tr *before) *sqlstore.Backend {
	r.t.Helper()
	db := tracedDB(r.t, tr)
	s, err := sqlstore.Open(db, pg.Dialect{}, sqlstore.WithTablePrefix(r.loc), sqlstore.WithClock(r.clk))
	if err != nil {
		r.t.Fatal(err)
	}
	return s.Backend()
}

// tracedDB is a pool of the test database whose statements tr sees.
func tracedDB(t *testing.T, tr pgx.QueryTracer) *sql.DB {
	t.Helper()
	cfg, err := pgx.ParseConfig(os.Getenv(enginetest.EnvPostgres))
	if err != nil {
		t.Fatal("the test database's address cannot be read") // the error may hold it
	}
	cfg.Tracer = tr
	db := stdlib.OpenDB(*cfg)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// TestReadsWithoutALockAreOneMoment (Postgres; design 6.5): the old child ended;
// below it G is done and has a detached child D. An operator resets G, which
// cancels D: never, before the new child is asked for, after, or between the
// start's reads of G and D. The start has a question each time; from G as it was
// and D as it is it would see none.
func TestReadsWithoutALockAreOneMoment(t *testing.T) {
	e := pgOnly(t)
	for _, when := range []string{"never", "before", "between", "after"} {
		r := newDeadRig(t, e)
		var g, d workflow.RunID
		x := r.replace(func(old backend.Claimed) {
			putChildCall(t, r.ctx, r.be, old, "g#0", journal.KindCall)
			ng := childRun(old, "g#0", "g", 0, 0)
			ng.Parent.Detached = true
			if _, err := r.be.Create(r.ctx, ng); err != nil {
				t.Fatal(err)
			}
			cg := r.take(ng.ID)[0]
			g = ng.ID
			putChildCall(t, r.ctx, r.be, cg, "d#0", journal.KindCall)
			nd := childRun(cg, "d#0", "d", 0, 0)
			nd.Parent.Detached = true
			if _, err := r.be.Create(r.ctx, nd); err != nil {
				t.Fatal(err)
			}
			d = nd.ID
			r.finish(r.take(d)[0])
			r.finish(cg)
			r.finish(old)
		})
		again := func(id workflow.RunID, from string) {
			l, err := r.be.AcquireForOperator(r.ctx, id)
			if err == nil {
				_, err = r.be.Reset(r.ctx, id, l, journal.ResetRequest{From: from})
			}
			if err != nil {
				t.Errorf("reset: %v", err)
			}
		}
		again(d, journal.FromBody)
		reset := func() { again(g, "d#0") }
		tr := &before{part: "UNION ALL", arg: string(d)}
		if when == "between" {
			tr.fn = reset
		}
		if when == "before" {
			reset()
		}
		y := x
		rig := *x.deadRig
		rig.be = r.traced(tr)
		y.deadRig = &rig
		c, err := y.anew()
		if when == "after" {
			reset()
		}
		if !errors.Is(err, journal.ErrUnsettled) {
			t.Errorf("reset %s: %+v, %v; want the question what became of the old runs", when, c, err)
		}
	}
}

// TestAMoveSeesARunThatChangesStatus (Postgres): a run goes from waiting to queued
// while a move looks for the runs of its pin. The move finds it: an operator goes
// on until the answer is 0.
func TestAMoveSeesARunThatChangesStatus(t *testing.T) {
	e := pgOnly(t)
	r := newDeadRig(t, e)
	c := r.running(nil)
	id := c.Row.ID
	if _, err := r.be.Settle(r.ctx, c.Lease, journal.Settlement{Run: id, Status: journal.RunWaiting}); err != nil {
		t.Fatal(err)
	}
	be := r.traced(&before{part: "status >=", arg: string(journal.RunWaiting), fn: func() {
		if _, err := r.be.Deliver(r.ctx, id, journal.Record{ID: "go"}); err != nil {
			t.Error(err)
		}
	}})
	if n, err := be.MoveMatching(r.ctx, backend.MoveFilter{Flow: "plan", Pin: 1}, 2, 10); err != nil || n != 1 {
		t.Fatalf("moved %d runs, %v; want 1", n, err)
	}
	if s := r.status(id); s != journal.RunQueued {
		t.Fatalf("the run is %s, want queued: the test did not change it", s)
	}
}

// TestAStartGetsThroughBesideChanges (Postgres): each try of a start finds that
// one more of the runs it read without a lock was written since. It locks those
// in the next try, so it gets through after all of them, more than the tries a
// deadlock is given.
func TestAStartGetsThroughBesideChanges(t *testing.T) {
	e := pgOnly(t)
	r := newDeadRig(t, e)
	var below []workflow.RunID
	x := r.replace(func(old backend.Claimed) {
		below = r.spawn(old, "m#0", 10, nil)
		for _, c := range r.take(below...) {
			r.finish(c)
		}
		r.finish(old)
	})
	left := slices.Clone(below)
	x.be = r.traced(&before{part: "sha256(state)", arg: string(x.old.Row.ID), every: true, fn: func() {
		if len(left) == 0 {
			return
		}
		if _, err := r.s.DB().Exec("UPDATE "+r.loc+"runs SET state = state || ' '::bytea WHERE id = $1", string(left[0])); err != nil {
			t.Error(err)
		}
		left = left[1:]
	}})
	if c, err := x.anew(); err != nil || c.ID == "" || len(left) > 0 {
		t.Fatalf("the new child: %+v, %v, with %d runs not written", c, err, len(left))
	}
}

// TestEndIsReadAfterTheLock (Postgres; design 6.2): a cancel that waits for
// the run's row stores an end after the wait, so a prune with a cut-off before
// the end committed never takes the run.
func TestEndIsReadAfterTheLock(t *testing.T) {
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
	r := newWakeRig(t, enginetest.Postgres(dsn))
	id := r.create("plan")
	tx, err := r.s.DB().BeginTx(r.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(r.ctx, "SELECT id FROM "+runsTable(r.e, r.loc)+" WHERE id = $1 FOR UPDATE", string(id)); err != nil {
		t.Fatal(err)
	}
	cancelled := make(chan error, 1)
	go func() { _, err := r.be.Cancel(r.ctx, id); cancelled <- err }()
	until(t, r.ctx, "the cancel to wait", func() bool {
		var n int
		err := r.s.DB().QueryRowContext(r.ctx, "SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%"+runsTable(r.e, r.loc)+"%'").Scan(&n)
		return err == nil && n > 0
	})
	waits, err := r.be.Now(r.ctx)
	if err != nil {
		t.Fatal(err)
	}
	var cut time.Time // later than any time the waiting cancel can have read
	until(t, r.ctx, "the database's clock to move on", func() bool { cut, err = r.be.Now(r.ctx); return err == nil && cut.After(waits) })
	if err := errors.Join(tx.Rollback(), <-cancelled); err != nil {
		t.Fatal(err)
	}
	if row, err := r.be.Get(r.ctx, workflow.RunRef{ID: id}); err != nil || row.Ended.Before(cut) {
		t.Fatalf("the run ended at %v (%v), though it was live at %v", row.Ended, err, cut)
	}
}
