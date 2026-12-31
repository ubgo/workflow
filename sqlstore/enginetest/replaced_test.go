package enginetest_test

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// called saves a call as a pass does once it named its child.
func (r *deadRig) called(c backend.Claimed, call, key string) {
	r.t.Helper()
	if err := r.be.Put(r.ctx, c.Row.ID, c.Lease, journal.Record{Key: call, ID: journal.SignalName(call), Kind: journal.KindCall, Action: "plan",
		Request: key, Child: key, Status: journal.StatusWaiting, Attempt: c.Begun.Attempt}); err != nil {
		r.t.Fatal(err)
	}
}

// replacing is a parent whose operator asked for a new child in place of old,
// with the call made again: anew starts it.
type replacing struct {
	*deadRig
	parent backend.Claimed
	old    backend.Claimed
	key    string
}

func (r replacing) anew() (backend.Created, error) {
	nr := childRun(r.parent, "pay#0", journal.WithDecline(r.key, 1), 0, 0)
	nr.Parent.Identity = r.key
	cs, err := r.be.Create(r.ctx, nr)
	if err != nil {
		return backend.Created{}, err
	}
	return cs[0], nil
}

// replace makes a parent and a running child of it, lets before work on the
// child, and resets the parent for a new one.
func (r *deadRig) replace(before func(old backend.Claimed)) replacing {
	r.t.Helper()
	p := r.running(nil)
	out := replacing{deadRig: r, parent: p, key: string(p.Row.ID) + "/kid"}
	r.called(p, "pay#0", out.key)
	nr := childRun(p, "pay#0", out.key, 0, 0)
	if _, err := r.be.Create(r.ctx, nr); err != nil {
		r.t.Fatal(err)
	}
	out.old = r.take(nr.ID)[0]
	before(out.old)
	if _, err := r.be.Settle(r.ctx, p.Lease, journal.Settlement{Run: p.Row.ID, Status: journal.RunFailed, Anchor: "pay#0", Err: &journal.SavedError{Msg: "no"}}); err != nil {
		r.t.Fatal(err)
	}
	lease, err := r.be.AcquireForOperator(r.ctx, p.Row.ID)
	if err != nil {
		r.t.Fatal(err)
	}
	if _, err := r.be.Reset(r.ctx, p.Row.ID, lease, journal.ResetRequest{From: "pay#0", NextKey: []string{"pay#0"}}); err != nil {
		r.t.Fatal(err)
	}
	out.parent = r.take(p.Row.ID)[0]
	r.called(out.parent, "pay#0", out.key)
	return out
}

// TestANewChildLocksNoneItReplaces (Postgres; design 6.5): a new child asks what
// stands of the one it replaces and of all below that one, whose rows are in
// other hands. They ended, so it only reads them, and waits for none.
func TestANewChildLocksNoneItReplaces(t *testing.T) {
	e := pgOnly(t)
	r := newDeadRig(t, e)
	var below workflow.RunID
	x := r.replace(func(old backend.Claimed) {
		below = r.spawn(old, "m#0", 1, nil)[0]
		r.finish(r.take(below)[0])
		r.finish(old)
	})
	db := e.Open(t, r.loc).DB()
	for _, id := range []workflow.RunID{x.old.Row.ID, below} {
		defer holdRow(t, db, r.loc+"runs", id)()
	}
	ctx, cancel := context.WithTimeout(r.ctx, 10*time.Second)
	defer cancel()
	x.ctx = ctx
	if c, err := x.anew(); err != nil || c.ID == "" || c.Existing {
		t.Fatalf("the new child: %+v, %v", c, err)
	}
}

// TestANewChildAsksToBeWoken: the old child was asked to stop by its operator
// alone, so nobody told it who waits. The start that waits for it writes that
// into it, though it had read it without a lock, and its end makes the parent due.
func TestANewChildAsksToBeWoken(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newDeadRig(t, e)
		x := r.replace(func(backend.Claimed) {})
		if c, err := x.anew(); err != nil || !c.Stopping || c.ID != "" || c.Existing {
			t.Fatalf("a new child while the old one runs: %+v, %v; want it to wait, and no run", c, err)
		}
		if n := r.count(e, "1 = 1"); n != 2 {
			t.Fatalf("there are %d runs, want the parent and its old child", n)
		}
		id := x.parent.Row.ID
		if _, err := r.be.Settle(r.ctx, x.parent.Lease, journal.Settlement{Run: id, Status: journal.RunWaiting}); err != nil {
			t.Fatal(err)
		}
		r.finish(x.old)
		if s := r.status(id); s != journal.RunQueued {
			t.Fatalf("the old child ended and its parent is %s, want queued", s)
		}
	})
}

// TestNewChildrenTakeOneLockOrder (Postgres; design 6.5): a new child is asked
// for at the moment the one it replaces ends, and the runs below that one. No
// write is aborted for a deadlock, and the start asked again has its answer.
func TestNewChildrenTakeOneLockOrder(t *testing.T) {
	r := newDeadRig(t, pgOnly(t))
	before := enginetest.Deadlocks()
	for round := range 16 {
		var kids []backend.Claimed
		x := r.replace(func(old backend.Claimed) { kids = r.take(r.spawn(old, "m#0", 8, nil)...) })
		start := make(chan struct{})
		var wg sync.WaitGroup
		for _, c := range append(kids, x.old) {
			wg.Go(func() {
				<-start
				s := doneSettle
				s.Run = c.Row.ID
				if _, err := r.be.Settle(r.ctx, c.Lease, s); err != nil {
					t.Errorf("round %d: an end: %v", round, err)
				}
			})
		}
		wg.Go(func() {
			<-start
			if _, err := x.anew(); err != nil && !errors.Is(err, journal.ErrUnsettled) {
				t.Errorf("round %d: the start: %v", round, err)
			}
		})
		close(start)
		wg.Wait()
		if c, err := x.anew(); !errors.Is(err, journal.ErrUnsettled) { // they ended after the operator's yes, done
			t.Fatalf("round %d: the start asked again: %+v, %v; want the question what became of the old runs", round, c, err)
		}
		if _, _, err := r.be.CancelMatching(r.ctx, backend.RunQuery{}); err != nil {
			t.Fatal(err)
		}
	}
	if n := enginetest.Deadlocks() - before; n != 0 {
		t.Fatalf("%d deadlocks: the writes do not take one lock order", n)
	}
}

// TestARefundIsTimedAsEndsAre: a refund made right after a run ended, by the
// database's own clock, is never saved as made before that end. The other way it
// is not saved as made after it.
func TestARefundIsTimedAsEndsAre(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		be := e.Open(t, e.Loc(t)).Backend()
		p, k := planRun(), planRun()
		if _, err := be.Create(ctx, p, k); err != nil {
			t.Fatal(err)
		}
		got := claimID(t, ctx, be, p.ID, k.ID)
		refund := func(i int) time.Time {
			t.Helper()
			key := "refund#" + strconv.Itoa(i)
			if err := be.Put(ctx, p.ID, got[p.ID].Lease, journal.Record{Key: key, ID: "refund", Kind: journal.KindDo, Action: "refund", Status: journal.StatusDone, Attempt: 1, Compensates: "pay#0"}); err != nil {
				t.Fatal(err)
			}
			v, err := be.View(ctx, p.ID)
			if err != nil {
				t.Fatal(err)
			}
			for _, rec := range v.Records {
				if rec.Key == key {
					return rec.Started
				}
			}
			t.Fatal("no record " + key)
			return time.Time{}
		}
		lease := got[k.ID].Lease
		for i := range 20 {
			first := refund(2 * i)
			if _, err := be.Settle(ctx, lease, journal.Settlement{Run: k.ID, Abandon: true}); err != nil {
				t.Fatal(err)
			}
			v, err := be.View(ctx, k.ID)
			if err != nil {
				t.Fatal(err)
			}
			if second := refund(2*i + 1); v.LastPass.Before(first) || second.Before(v.LastPass) {
				t.Fatalf("a refund at %v, a pass that ended at %v, a refund at %v: want them in this order", first, v.LastPass, second)
			}
			lease = claimID(t, ctx, be, k.ID)[k.ID].Lease
		}
	})
}

// TestAStoppedChildAsksBesideItsSiblings (Postgres; design 6.5): a child stops
// with a question, its parent waits for it, and the parent's own answer looks at
// a sibling, whose row is in other hands. The child's settle waits for none.
func TestAStoppedChildAsksBesideItsSiblings(t *testing.T) {
	e := pgOnly(t)
	r := newDeadRig(t, e)
	p := r.running(nil)
	var kids []backend.Claimed
	var waits []journal.Waiting
	for _, call := range []string{"a#0", "b#0"} {
		r.called(p, call, string(p.Row.ID)+call)
		nr := childRun(p, call, string(p.Row.ID)+call, 0, 0)
		if _, err := r.be.Create(r.ctx, nr); err != nil {
			t.Fatal(err)
		}
		kids = append(kids, r.take(nr.ID)[0])
		waits = append(waits, journal.Waiting{Kind: journal.KindCall, Key: call, Child: nr.Key,
			Signal: journal.Address{Instance: p.Begun.Instance, Attempt: p.Begun.Attempt, Key: call}.EndSignal()})
	}
	park := journal.Settlement{Run: p.Row.ID, Status: journal.RunWaiting, Waits: waits[:1]}
	r.finish(kids[1])
	for r.status(p.Row.ID) != journal.RunWaiting { // the end above woke its first pass
		if _, err := r.be.Settle(r.ctx, p.Lease, park); err != nil {
			t.Fatal(err)
		}
		if r.status(p.Row.ID) == journal.RunQueued {
			p = r.take(p.Row.ID)[0]
		}
	}
	defer holdRow(t, e.Open(t, r.loc).DB(), r.loc+"runs", kids[1].Row.ID)()
	ctx, cancel := context.WithTimeout(r.ctx, 10*time.Second)
	defer cancel()
	_, err := r.be.Settle(ctx, kids[0].Lease, journal.Settlement{Run: kids[0].Row.ID, Status: journal.RunChanged, Err: &journal.SavedError{Msg: "asks", Code: "changed+" + journal.CodeUnsettled}})
	if err != nil {
		t.Fatal(err)
	}
	if s := r.status(p.Row.ID); s != journal.RunChanged {
		t.Fatalf("the parent is %s, want changed", s)
	}
}

// TestAFamilyIsReadWithoutLocks (Postgres; design 6.5): a parent gave back what
// its child did. The refusal of a reset or a resume of that child lists the whole
// family, and so does the parent's own reset, which is allowed: none waits for a
// sibling whose row is in other hands.
func TestAFamilyIsReadWithoutLocks(t *testing.T) {
	r := newDeadRig(t, pgOnly(t))
	p := r.running(nil)
	var kids []backend.Claimed
	for _, call := range []string{"a#0", "b#0"} {
		putChildCall(t, r.ctx, r.be, p, call, journal.KindCall)
		nr := childRun(p, call, string(p.Row.ID)+call, 0, 0)
		if _, err := r.be.Create(r.ctx, nr); err != nil {
			t.Fatal(err)
		}
		kids = append(kids, r.take(nr.ID)[0])
	}
	r.finish(kids[1])
	if err := r.be.Put(r.ctx, kids[0].Row.ID, kids[0].Lease, journal.Record{Key: "card#0", ID: "card", Kind: journal.KindDo, Status: journal.StatusDone, Attempt: 1}); err != nil {
		t.Fatal(err)
	}
	failed := journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "down"}}
	settle := func(c backend.Claimed) {
		t.Helper()
		s := failed
		s.Run = c.Row.ID
		if _, err := r.be.Settle(r.ctx, c.Lease, s); err != nil {
			t.Fatal(err)
		}
	}
	settle(kids[0])
	for _, rec := range []journal.Record{
		{Key: "refund#0", ID: "refund", Kind: journal.KindDo, Status: journal.StatusDone, Attempt: 1, Compensates: "a#0"},
		{Key: "late#0", ID: "late", Kind: journal.KindDo, Status: journal.StatusFailed, Attempt: 1, Definite: true},
	} {
		if err := r.be.Put(r.ctx, p.Row.ID, p.Lease, rec); err != nil {
			t.Fatal(err)
		}
	}
	settle(p)
	defer holdRow(t, r.s.DB(), r.loc+"runs", kids[1].Row.ID)()
	ctx, cancel := context.WithTimeout(r.ctx, 10*time.Second)
	defer cancel()
	reset := func(id workflow.RunID, from string) error {
		l, err := r.be.AcquireForOperator(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		_, err = r.be.Reset(ctx, id, l, journal.ResetRequest{From: from})
		if err != nil {
			_, _ = r.be.Settle(r.ctx, l, journal.Settlement{Run: id, Abandon: true})
		}
		return err
	}
	var no *journal.ForwardError
	if err := reset(kids[0].Row.ID, "card#0"); !errors.As(err, &no) {
		t.Errorf("the child's reset: %v; want it refused over the refund", err)
	}
	if _, err := r.be.Resume(ctx, kids[0].Row.ID); !errors.As(err, &no) {
		t.Errorf("the child's resume: %v; want it refused over the refund", err)
	}
	if err := reset(p.Row.ID, "late#0"); err != nil {
		t.Errorf("the parent's reset: %v", err)
	}
}

// TestASpawnReplacesManyRunningChildren (design 6.2.3): an operator asked for a
// whole Spawn anew while its children still run. Every start writes into the
// child it waits for, and all are answered at once, however many they are.
func TestASpawnReplacesManyRunningChildren(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		for _, n := range []int{1, 20} {
			r := newDeadRig(t, e)
			p := r.running(nil)
			ids := r.spawn(p, "m#0", n, nil)
			for range 3 {
				r.take()
			}
			if got := r.count(e, "flow = 'kids' AND status = 'running'"); got != len(ids) {
				t.Fatal(got)
			}
			if _, err := r.be.Settle(r.ctx, p.Lease, journal.Settlement{Run: p.Row.ID, Status: journal.RunFailed, Anchor: "m#0", Err: &journal.SavedError{Msg: "no"}}); err != nil {
				t.Fatal(err)
			}
			lease, err := r.be.AcquireForOperator(r.ctx, p.Row.ID)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := r.be.Reset(r.ctx, p.Row.ID, lease, journal.ResetRequest{From: "m#0", NextKey: []string{"m#0"}}); err != nil {
				t.Fatal(err)
			}
			p = r.take(p.Row.ID)[0]
			putChildCall(t, r.ctx, r.be, p, "m#0", journal.KindSpawn)
			var kids []backend.NewRun
			for i := range n {
				id := string(p.Row.ID) + "m#0" + strconv.Itoa(i)
				k := childRun(p, "m#0", journal.WithDecline(id, 1), n, i)
				k.Parent.Identity, k.Flow = id, "kids"
				kids = append(kids, k)
			}
			cs, err := r.be.Create(r.ctx, kids...)
			stopping := 0
			for _, c := range cs {
				if c.Stopping {
					stopping++
				}
			}
			if err != nil || stopping != n {
				t.Errorf("n=%d: %d of the starts wait, %v; want all, no error", n, stopping, err)
			}
		}
	})
}
