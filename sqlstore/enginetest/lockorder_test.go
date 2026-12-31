package enginetest_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// heldKids is a parent whose children, once begun, wait until they are let go.
type heldKids struct {
	kid, parent workflow.Flow[int, int]
	gate        atomic.Pointer[chan struct{}] // closed: the children end
	started     atomic.Int64
	told        bell // of each start
}

func newHeldKids() *heldKids {
	f := &heldKids{}
	f.kid = workflow.Define("lo-kid", func(ctx workflow.Ctx, i int) (int, error) {
		f.started.Add(1)
		f.told.ring()
		<-*f.gate.Load()
		return i, nil
	})
	f.parent = workflow.Define("lo-parent", func(ctx workflow.Ctx, n int) (int, error) {
		g, err := workflow.Spawn(ctx, "kids", f.kid, firstInts(n))
		if err != nil {
			return 0, err
		}
		if _, err := workflow.Wait(ctx, "all", g.Done()); err != nil {
			return 0, err
		}
		return n, nil
	})
	return f
}

// start starts a parent of kids children, and waits until running of them run.
// letGo lets them all end.
func (f *heldKids) start(
	t *testing.T, ctx context.Context, eng *engine.Engine, kids int, running int64,
) (h workflow.Handle[int], letGo func()) {
	t.Helper()
	gate := make(chan struct{})
	f.gate.Store(&gate)
	f.started.Store(0)
	h, err := f.parent.Start(ctx, eng, kids)
	if err != nil {
		t.Fatal(err)
	}
	f.told.until(t, ctx, "the children to start", func() bool { return f.started.Load() >= running })
	return h, func() { close(gate) }
}

// TestCancelAndChildEndsTakeOneLockOrder: a cancel of a parent whose children end
// at the same moment locks the tree bottom-up, as each child's end does. If the
// cancel held the parent and the group row and then waited on a running child,
// whose end holds the child and waits on the group row, Postgres would abort one
// of the two. The test counts the deadlocks across rounds of such races.
func TestCancelAndChildEndsTakeOneLockOrder(t *testing.T) {
	dsn := enginetest.PostgresDSN(t)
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
	f := newHeldKids()
	eng := engine.New(s.Backend(), engine.Poll(10*time.Millisecond))
	w := eng.Worker(engine.Slots(slots))
	if err := w.Register(f.parent, f.kid); err != nil {
		t.Fatal(err)
	}
	runWorker(t, ctx, w)

	watch, met := e.Open(t, loc).DB(), 0
	before := enginetest.Deadlocks()
	for r := range rounds {
		h, letGo := f.start(t, ctx, eng, kids, slots-2) // most slots run a child; the rest of the children are queued
		waited := watchWaits(ctx, watch, loc)
		var wg sync.WaitGroup
		wg.Go(letGo)
		wg.Go(func() {
			if err := h.Cancel(ctx); err != nil {
				t.Errorf("round %d: cancel: %v", r, err)
			}
		})
		wg.Wait()
		until(t, ctx, "the parent to end", func() bool {
			info, err := h.Info(ctx)
			return err == nil && (info.Status == workflow.StatusCancelled || info.Status == workflow.StatusDone)
		})
		if waited() {
			met++
		}
	}
	liveKids := "SELECT COUNT(*) FROM " + e.Table(loc, "runs") + " WHERE flow = 'lo-kid' AND status NOT IN ('done', 'cancelled')"
	until(t, ctx, "every child to end: cancelled, or done when its end came first", func() bool {
		var live int
		err := s.DB().QueryRowContext(ctx, liveKids).Scan(&live)
		return err == nil && live == 0
	})
	if got := enginetest.Deadlocks() - before; got != 0 {
		t.Fatalf("%d deadlocks in %d rounds of a cancel racing %d child ends: the writes do not take one lock order", got, rounds, kids)
	}
	if met == 0 {
		t.Errorf("no write waited for another in %d rounds: the race did not happen", rounds)
	}
}

// TestResetLocksBelowARunningChild (Postgres): a running child is
// locked before the run being reset. An ended run below it is only read, so the
// reset does not wait for the write that holds it.
func TestResetLocksBelowARunningChild(t *testing.T) {
	e := enginetest.PostgresOnly(t)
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
	failed := journal.Settlement{Run: p.Row.ID, Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}}
	if _, err := r.be.Settle(r.ctx, p.Lease, failed); err != nil {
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

// TestAdmitLocksTheSubtreeFirst (Postgres): a refused admission of a
// run asked to cancel ends it, and its children are locked before it.
func TestAdmitLocksTheSubtreeFirst(t *testing.T) {
	e := enginetest.PostgresOnly(t)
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
	admitted := false
	go func() {
		ok, _, err := r.be.Admit(r.ctx, backend.Admission{Run: p.Row.ID, Lease: p.Lease, Keys: []journal.LimitKey{{Key: "lim", Max: 1}}})
		admitted = ok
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
	if up, below := r.status(p.Row.ID), r.status(kid.ID); admitted || up != journal.RunCancelled || below != journal.RunCancelled {
		t.Errorf("admitted %v, the run is %s and its child %s; want a refusal that cancels both", admitted, up, below)
	}
}

// TestReadsWithoutALockAreOneMoment (Postgres): the old child ended;
// below it G is done and has a detached child D. An operator resets G, which
// cancels D: never, before the new child is asked for, after, or between the
// start's reads of G and D. The start has a question each time; from G as it was
// and D as it is it would see none.
func TestReadsWithoutALockAreOneMoment(t *testing.T) {
	e := enginetest.PostgresOnly(t)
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
		resets := 0
		reset := func() { resets++; again(g, "d#0") }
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
		if (when != "never") != (resets == 1) {
			t.Errorf("reset %s: it ran %d times: the start no longer reads D in the statement this test waits for", when, resets)
		}
	}
}

// TestAMoveSeesARunThatChangesStatus (Postgres): a run goes from waiting to queued
// while a move looks for the runs of its pin. The move finds it: an operator goes
// on until the answer is 0.
func TestAMoveSeesARunThatChangesStatus(t *testing.T) {
	e := enginetest.PostgresOnly(t)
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
	e := enginetest.PostgresOnly(t)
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

// TestEndIsReadAfterTheLock (Postgres): a cancel that waits for
// the run's row stores an end after the wait, so a prune with a cut-off before
// the end committed never takes the run.
func TestEndIsReadAfterTheLock(t *testing.T) {
	r := newWakeRig(t, enginetest.PostgresOnly(t))
	id := r.create("plan")
	tx, err := r.s.DB().BeginTx(r.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(r.ctx, "SELECT id FROM "+r.e.Table(r.loc, "runs")+" WHERE id = $1 FOR UPDATE", string(id)); err != nil {
		t.Fatal(err)
	}
	cancelled := make(chan error, 1)
	go func() { _, err := r.be.Cancel(r.ctx, id); cancelled <- err }()
	waiting := "SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%" + r.e.Table(r.loc, "runs") + "%'"
	until(t, r.ctx, "the cancel to wait", func() bool {
		var n int
		err := r.s.DB().QueryRowContext(r.ctx, waiting).Scan(&n)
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
