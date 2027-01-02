package enginetest_test

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

func times(n int, flow string) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = flow
	}
	return out
}

// giveUp is a way a woken waiter lets go of its chance at the shared key "ws".
type giveUp struct {
	name string
	do   func(r *wakeRig, c backend.Claimed)
}

func giveUps() []giveUp {
	return []giveUp{
		{"refused on its second key", func(r *wakeRig, c backend.Claimed) {
			if r.admit(c, "ws", "stopped") {
				r.t.Fatal("a run was admitted under a cap of 0")
			}
		}},
		{"names the key no more", func(r *wakeRig, c backend.Claimed) {
			if r.admit(c, "stopped") {
				r.t.Fatal("a run was admitted under a cap of 0")
			}
		}},
		{"admitted without the key", func(r *wakeRig, c backend.Claimed) { // and runs on
			if !r.admit(c, "own:"+string(c.Row.ID)) {
				r.t.Fatal("a run was refused on a key of its own")
			}
		}},
		{"given back for later", func(r *wakeRig, c backend.Claimed) {
			r.settle(c, journal.Settlement{Abandon: true, DueAt: time.Now().Add(time.Hour)})
		}},
		{"failed before its admission", func(r *wakeRig, c backend.Claimed) {
			r.settle(c, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}})
		}},
	}
}

// lastWaiter is the waiter of flow that is due last.
func lastWaiter(r *wakeRig, flow string) workflow.RunID {
	r.t.Helper()
	page, err := r.be.Query(r.ctx, backend.RunQuery{Flow: flow, Statuses: []workflow.RunStatus{journal.RunQueued}})
	if err != nil {
		r.t.Fatal(err)
	}
	last := page.Runs[0]
	for _, x := range page.Runs {
		if x.DueAt.After(last.DueAt) {
			last = x
		}
	}
	return last.ID
}

// giveUpUntil lets each claimed waiter of flow give up, until the last one is
// claimed and admitted.
func giveUpUntil(r *wakeRig, flow string, last workflow.RunID, leave giveUp) {
	r.t.Helper()
	for range 40 {
		cs := r.claim(100, flow)
		if len(cs) == 0 {
			break
		}
		for _, c := range cs {
			if c.Row.ID == last {
				if !r.admit(c, "ws") {
					r.t.Fatal("the last waiter was refused beside a free slot")
				}
				return
			}
			leave.do(r, c)
		}
	}
	r.t.Fatal("the last waiter was never claimable beside a free slot")
}

// TestRefusedWaiterPassesTheWakeOn: twenty waiters of a key all belong to a tenant
// whose own limit admits none, and one behind them does not. When the key's slot
// is freed, each woken waiter that is refused on its tenant's key, admitted
// without the shared one, given back without an admission, or failed before one,
// passes the wake on, until the last waiter runs.
func TestRefusedWaiterPassesTheWakeOn(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		for _, leave := range giveUps() {
			t.Run(leave.name, func(t *testing.T) {
				r := newWakeRig(t, e)
				if err := r.be.SetLimit(r.ctx, "stopped", backend.MaxRuns(0)); err != nil {
					t.Fatal(err)
				}
				h := r.holder("plan", append(times(20, "plan"), "plan")...)
				last := lastWaiter(r, "plan")
				r.settle(h, doneSettle)
				giveUpUntil(r, "plan", last, leave)
			})
		}
	})
}

// TestAWaiterPastItsTimeoutPassesTheSlotOn: the timeout of the first waiter ended before it
// was due, so it may ask again at any time. It is offered the free slot, and ends before its
// admission. The next waiter gets the slot then.
func TestAWaiterPastItsTimeoutPassesTheSlotOn(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newWakeRig(t, e)
		h := r.holder("other", "plan", "plan")
		last := lastWaiter(r, "plan")
		q := "UPDATE " + e.Table(r.loc, "runs") + " SET recheck_at = wake_at - 1000000000 WHERE flow = 'plan' AND id <> " + ph(e, 1)
		if _, err := r.s.DB().ExecContext(r.ctx, q, string(last)); err != nil {
			t.Fatal(err)
		}
		r.settle(h, doneSettle)
		cs := r.claim(10, "plan")
		if len(cs) != 1 || cs[0].Row.ID == last {
			t.Fatalf("setting: a claim took %d waiters for one slot, want the first", len(cs))
		}
		r.settle(cs[0], journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "its time is over"}})
		if cs := r.claim(10, "plan"); len(cs) != 1 || !r.admit(cs[0], "ws") {
			t.Errorf("a claim took %d runs, want the last waiter, for the free slot", len(cs))
		}
	})
}

// TestUnservedWaitersHideNoOther: waiters no live worker serves
// stand first in line for a key; a freed slot still reaches the waiter behind
// them that a worker does serve.
func TestUnservedWaitersHideNoOther(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newWakeRig(t, e)
		h := r.holder("plan", append(times(20, "front"), "behind")...)
		r.settle(h, doneSettle)
		cs := r.claim(10, "behind")
		if len(cs) != 1 || !r.admit(cs[0], "ws") {
			t.Fatalf("claimed %d runs, want the waiter behind, admitted", len(cs))
		}
	})
}

// TestUnpauseRacesTheEndOfAHolder (Postgres): an unpause judges the waiters it covers
// while the run that holds their key, of another flow, ends. Whichever commits first,
// a waiter is claimable after both. A trigger stops the statement in which the unpause
// judges them until the end is over or waits.
func TestUnpauseRacesTheEndOfAHolder(t *testing.T) {
	r := newWakeRig(t, enginetest.PostgresOnly(t))
	h := r.holder("other", "plan", "plan")
	if err := r.be.SetPaused(r.ctx, backend.PauseTarget{Flow: "plan"}, true); err != nil {
		t.Fatal(err)
	}
	judging, goOn := stopWrites(t, r.ctx, r.s.DB(), r.loc, "BEFORE UPDATE OF claim_at", "WHEN (NEW.flow = 'plan' AND NEW.paused = 0)")
	unpaused := make(chan error, 1)
	go func() { unpaused <- r.be.SetPaused(r.ctx, backend.PauseTarget{Flow: "plan"}, false) }()
	judging()
	ended := overOrWaits(t, r.ctx, r.s.DB(), r.loc, func() error {
		s := doneSettle
		s.Run = h.Row.ID
		_, err := r.be.Settle(r.ctx, h.Lease, s)
		return err
	})
	goOn()
	ended()
	if err := <-unpaused; err != nil {
		t.Fatal(err)
	}
	if cs := r.claim(10, "plan"); len(cs) == 0 {
		t.Fatal("no waiter is claimable: the slot is free and nothing is paused")
	}
}

// TestSameKeyTwiceIsOneSlot: a start that names one limit key twice is made,
// and its admission takes one slot.
func TestSameKeyTwiceIsOneSlot(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newWakeRig(t, e)
		nr := planRun()
		nr.Limits = []journal.LimitKey{{Key: "ws", Max: 1}, {Key: "ws", Max: 1}}
		if _, err := r.be.Create(r.ctx, nr); err != nil {
			t.Fatal(err)
		}
		cs := r.claim(1, "plan")
		if len(cs) != 1 || !r.admit(cs[0], "ws", "ws") {
			t.Fatal("the run was not admitted under a cap of 1")
		}
		if n, _, err := r.be.Holding(r.ctx, "ws"); err != nil || n != 1 {
			t.Fatalf("the key has %d holders (%v), want 1", n, err)
		}
	})
}

// busyUnderTheKey starts runs of flow, admits them under "ws" and ends them, until
// stop is closed. It tells ended once, after its first run.
func busyUnderTheKey(r *wakeRig, flow string, stop <-chan struct{}, ended chan<- struct{}) {
	tell := sync.OnceFunc(func() { ended <- struct{}{} })
	for {
		select {
		case <-stop:
			return
		default:
		}
		r.create(flow)
		for _, c := range r.claim(1, flow) {
			if r.admit(c, "ws") {
				r.settle(c, doneSettle)
				tell()
			}
		}
	}
}

// TestWaitersWritesTakeOneLockOrder (Postgres): while runs start, are admitted
// and end under a key without pause, others that wait for the key are cancelled
// all at once, and more are signalled and cancelled one by one. No write is
// aborted for a deadlock, and every cancel is done.
func TestWaitersWritesTakeOneLockOrder(t *testing.T) {
	dsn := enginetest.PostgresDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Second)
	defer cancel()
	r := newWakeRig(t, enginetest.Postgres(dsn))
	r.ctx = ctx
	const loops = 4
	h := r.holder("plan", append(times(60, "bulk"), times(12, "one")...)...)
	page, err := r.be.Query(ctx, backend.RunQuery{Flow: "one"})
	if err != nil {
		t.Fatal(err)
	}
	before := enginetest.Deadlocks()
	r.settle(h, doneSettle)
	stop, ended := make(chan struct{}), make(chan struct{}, loops)
	var wg sync.WaitGroup
	for i := range loops {
		wg.Go(func() { busyUnderTheKey(r, "busy"+strconv.Itoa(i), stop, ended) })
	}
	end := sync.OnceFunc(func() { close(stop); wg.Wait() })
	defer end()       // also when the test gives up: a loop fails the test only while it runs
	for range loops { // each loop has had the slot, and goes on: the cancels meet every step of theirs
		arrives(t, ctx, ended, "every loop to end a run")
	}
	if n, _, err := r.be.CancelMatching(ctx, backend.RunQuery{Flow: "bulk"}); err != nil || n != 60 {
		t.Errorf("cancelled %d of 60 waiters: %v", n, err)
	}
	for i, row := range page.Runs {
		signal := journal.Record{ID: "go", DeliveryID: strconv.Itoa(i), Output: []byte(`1`), Codec: "json"}
		if _, err := r.be.Deliver(ctx, row.ID, signal); err != nil {
			t.Errorf("signal: %v", err)
		}
		if _, err := r.be.Cancel(ctx, row.ID); err != nil {
			t.Errorf("cancel: %v", err)
		}
	}
	end()
	if n := r.countRuns("flow IN ('bulk', 'one') AND status <> 'cancelled'"); n != 0 {
		t.Errorf("%d of 72 cancelled waiters are not cancelled", n)
	}
	if got := enginetest.Deadlocks() - before; got != 0 {
		t.Fatalf("%d deadlocks between a freed slot and the writes of its waiters", got)
	}
}

// TestPassedOverWaiterIsWokenLater (Postgres): the only waiter of a key is held
// by another write when the slot is freed, and that write rolls back, so it
// never wakes the key itself. The holder's end does not wait for it, and a
// later claim takes the waiter.
func TestPassedOverWaiterIsWokenLater(t *testing.T) {
	r := newWakeRig(t, enginetest.PostgresOnly(t))
	h := r.holder("other", "plan")
	tx, err := r.s.DB().BeginTx(r.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(r.ctx, "SELECT id FROM "+r.e.Table(r.loc, "runs")+" WHERE flow = 'plan' FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	r.settle(h, doneSettle)
	if took := time.Since(began); took > 5*time.Second {
		t.Fatalf("the holder's end took %s behind a write of a waiter", took)
	}
	if cs := r.claim(1, "plan"); len(cs) != 0 {
		t.Fatal("a claim took a run another write holds")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if cs := r.claim(1, "plan"); len(cs) == 1 {
			if !r.admit(cs[0], "ws") {
				t.Fatal("the waiter was refused beside a free slot")
			}
			return
		}
	}
	t.Fatal("the waiter is never claimable, though the slot is free and nothing holds it")
}

// TestUnreadableWaitersHideNoOther: the first twelve waiters of a key cannot be
// read; the healthy one behind them gets the freed slot.
func TestUnreadableWaitersHideNoOther(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newWakeRig(t, e)
		h := r.holder("other", append(times(12, "plan"), "plan")...)
		table := e.Table(r.loc, "runs")
		q := "UPDATE " + table + " SET state = " + ph(e, 1) + " WHERE flow = 'plan'" +
			" AND wake_at < (SELECT MAX(wake_at) FROM " + table + " WHERE flow = 'plan')"
		res, err := r.s.DB().ExecContext(r.ctx, q, []byte("not json"))
		if err != nil {
			t.Fatal(err)
		}
		if n, err := res.RowsAffected(); err != nil || n != 12 {
			t.Fatalf("%d waiters were damaged, %v; want 12", n, err)
		}
		r.settle(h, doneSettle)
		for range 13 { // each claim passes over one, and the slot is the next one's
			if cs := r.claim(10, "plan"); len(cs) == 1 {
				if !r.admit(cs[0], "ws") {
					t.Fatal("the healthy waiter was refused beside a free slot")
				}
				return
			}
		}
		t.Fatal("the healthy waiter is never claimable behind the damaged ones")
	})
}

// TestAnUnreadableRunLeavesItsOffer: a worker takes a waiter for the free slot,
// saves it in a form this release cannot read, and dies. The claim that passes
// over the run after its lease gives the slot to the next waiter.
func TestAnUnreadableRunLeavesItsOffer(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		clk := clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC))
		r := newWakeRig(t, e, sqlstore.WithClock(clk))
		h := r.holder("other", "plan", "plan")
		r.settle(h, doneSettle)
		dead := r.claim(10, "plan")
		if len(dead) != 1 {
			t.Fatalf("a claim took %d waiters for one slot", len(dead))
		}
		q := "UPDATE " + e.Table(r.loc, "runs") + " SET state = " + ph(e, 1) + " WHERE id = " + ph(e, 2)
		if _, err := r.s.DB().ExecContext(r.ctx, q, []byte("not json"), string(dead[0].Row.ID)); err != nil {
			t.Fatal(err)
		}
		clk.Advance(time.Hour)
		r.claim(10, "plan") // passes over it
		if cs := r.claim(10, "plan"); len(cs) != 1 || !r.admit(cs[0], "ws") {
			t.Fatalf("a claim took %d runs, want the next waiter, for the free slot", len(cs))
		}
	})
}

// TestAWaiterLetGoInBetweenLosesNoOffer (Postgres): the first waiter's row is
// held by another write while a slot is offered, so the second waiter gets the
// offer, and that write rolls back before the offers too many are taken back.
func TestAWaiterLetGoInBetweenLosesNoOffer(t *testing.T) {
	r := newWakeRig(t, enginetest.PostgresOnly(t))
	r.holder("other", "plan", "plan")
	table := r.e.Table(r.loc, "runs")
	offered, goOn := stopWrites(t, r.ctx, r.s.DB(), r.loc, "BEFORE UPDATE OF claim_at",
		"WHEN (NEW.flow = 'plan' AND OLD.claim_at IS NULL AND NEW.blocked IS NOT NULL)")
	tx, err := r.s.DB().BeginTx(r.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(r.ctx, "SELECT id FROM "+table+" WHERE flow = 'plan' ORDER BY wake_at LIMIT 1 FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	set := make(chan error, 1)
	go func() { set <- r.be.SetLimit(r.ctx, "ws", backend.MaxRuns(2)) }()
	offered()
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	goOn()
	if err := <-set; err != nil {
		t.Fatal(err)
	}
	if len(r.claim(10, "plan")) == 0 {
		t.Fatal("one slot is free, and neither of two waiters is claimable")
	}
}

// TestACancelledUnreadableRunLeavesItsOffer: as above, but a cancel was asked of
// the run, so no claim takes it, and its end fails while nobody can read it.
func TestACancelledUnreadableRunLeavesItsOffer(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		clk := clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC))
		r := newWakeRig(t, e, sqlstore.WithClock(clk))
		h := r.holder("other", "plan", "plan")
		r.settle(h, doneSettle)
		dead := r.claim(10, "plan")
		if len(dead) != 1 {
			t.Fatalf("a claim took %d waiters for one slot", len(dead))
		}
		if _, err := r.be.Cancel(r.ctx, dead[0].Row.ID); err != nil {
			t.Fatal(err)
		}
		q := "UPDATE " + e.Table(r.loc, "runs") + " SET state = " + ph(e, 1) + " WHERE id = " + ph(e, 2)
		if _, err := r.s.DB().ExecContext(r.ctx, q, []byte("not json"), string(dead[0].Row.ID)); err != nil {
			t.Fatal(err)
		}
		clk.Advance(time.Hour)
		if cs := r.claim(10, "plan"); len(cs) != 1 || !r.admit(cs[0], "ws") {
			t.Fatalf("a claim took %d runs, want the next waiter, for the free slot", len(cs))
		}
	})
}

// TestALiftedCapWritesEachWaiterOnce (Postgres, whose rows say which write made
// them): with 400 runs waiting for a key whose cap was lifted, an admission
// makes the next one due and writes to no other.
func TestALiftedCapWritesEachWaiterOnce(t *testing.T) {
	r := newWakeRig(t, enginetest.PostgresOnly(t))
	r.holder("other", times(400, "plan")...)
	if err := r.be.SetLimit(r.ctx, "ws", backend.NoLimit); err != nil {
		t.Fatal(err)
	}
	cs := r.claim(1, "plan")
	if len(cs) != 1 || !r.admit(cs[0], "ws") {
		t.Fatalf("a claim took %d waiters, want 1, admitted under no limit", len(cs))
	}
	var n int
	table := r.e.Table(r.loc, "runs")
	q := "SELECT COUNT(*) FROM " + table + " WHERE blocked IS NOT NULL AND xmin = (SELECT xmin FROM " + table + " WHERE id = $1)"
	if err := r.s.DB().QueryRowContext(r.ctx, q, string(cs[0].Row.ID)).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("one admission wrote to %d waiters, want the 1 it made due", n)
	}
}

// slotTrees are trees of a dead rig whose runs of the flow "mid" want the one slot
// of the key "ws".
type slotTrees struct{ *deadRig }

// claimMid claims up to n runs of the flow "mid".
func (r slotTrees) claimMid(n int) []backend.Claimed {
	r.t.Helper()
	req := planClaim(n)
	req.Flows = map[string]backend.ServedFlow{"mid": planClaim(1).Flows["plan"]}
	cs, _, err := r.be.Claim(r.ctx, req)
	if err != nil {
		r.t.Fatal(err)
	}
	return cs
}

func (r slotTrees) admit(c backend.Claimed) bool {
	r.t.Helper()
	keys := []journal.LimitKey{{Key: "ws", Max: 1, ReleaseWhileWaiting: true}}
	ok, _, err := r.be.Admit(r.ctx, backend.Admission{Run: c.Row.ID, Lease: c.Lease, Keys: keys})
	if err != nil {
		r.t.Fatal(err)
	}
	return ok
}

// holder is a run that has the slot, and a lease of a day.
func (r slotTrees) holder() backend.Claimed {
	r.t.Helper()
	h := r.running(nil)
	if !r.admit(h) {
		r.t.Fatal("holder")
	}
	if _, err := r.be.Renew(r.ctx, h.Row.ID, h.Lease, 24*time.Hour); err != nil {
		r.t.Fatal(err)
	}
	return h
}

// refusedMids makes twelve runs below top, with twenty queued children each, that
// were refused the slot and wait for it.
func (r slotTrees) refusedMids(top backend.Claimed) (mids, kids []workflow.RunID) {
	r.t.Helper()
	mids = r.spawn(top, "m#0", 12, func(k *backend.NewRun) { k.Flow = "mid" })
	claimAll := func() []backend.Claimed {
		r.t.Helper()
		cs := r.claimMid(100)
		if len(cs) != len(mids) {
			r.t.Fatalf("a claim took %d of the %d runs below", len(cs), len(mids))
		}
		return cs
	}
	for _, c := range claimAll() {
		kids = append(kids, r.spawn(c, "k#0", 20, nil)...)
		if _, err := r.be.Settle(r.ctx, c.Lease, journal.Settlement{Run: c.Row.ID, Status: journal.RunWaiting}); err != nil {
			r.t.Fatal(err)
		}
	}
	for _, id := range mids {
		if _, err := r.be.Deliver(r.ctx, id, journal.Record{ID: "go"}); err != nil {
			r.t.Fatal(err)
		}
	}
	for _, c := range claimAll() {
		if r.admit(c) {
			r.t.Fatal("admitted")
		}
	}
	return mids, kids
}

// outsider makes a run of another tree that was refused the slot too, after the others.
func (r slotTrees) outsider() workflow.RunID {
	r.t.Helper()
	r.clk.Advance(time.Second)
	out := planRun()
	out.Flow = "mid"
	if _, err := r.be.Create(r.ctx, out); err != nil {
		r.t.Fatal(err)
	}
	if cs := r.claimMid(5); len(cs) != 1 || r.admit(cs[0]) {
		r.t.Fatal("the outsider")
	}
	return out.ID
}

// handedOut reports whether claims over the next 20 minutes hand run out.
func (r slotTrees) handedOut(run workflow.RunID) bool {
	r.t.Helper()
	for range 10 {
		r.clk.Advance(2 * time.Minute)
		if slices.ContainsFunc(r.claimMid(5), func(c backend.Claimed) bool { return c.Row.ID == run }) {
			return true
		}
	}
	return false
}

// TestHeldDownRunsTakeNoWake: the runs between a dead one and the runs below it
// wait for a slot of a key, and stay held down, since one below them cannot be
// read. The freed slot goes to the run of another tree.
func TestHeldDownRunsTakeNoWake(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		for _, broken := range []bool{false, true} {
			r := slotTrees{newDeadRig(t, e)}
			holder := r.holder()
			top := r.running(nil)
			mids, kids := r.refusedMids(top)
			out := r.outsider()
			r.die(top.Row.ID)
			if broken {
				q := "UPDATE " + e.Table(r.loc, "runs") + " SET state = " + ph(e, 1) + " WHERE id = " + ph(e, 2)
				if _, err := r.s.DB().Exec(q, []byte("{"), string(slices.Max(kids))); err != nil {
					t.Fatal(err)
				}
			}
			r.other(0)
			for _, id := range mids { // writes their rows again
				if _, err := r.be.Deliver(r.ctx, id, journal.Record{ID: "go"}); err != nil && !errors.Is(err, journal.ErrRunEnded) {
					t.Fatal(err)
				}
			}
			r.finish(holder)
			if !r.handedOut(out) {
				t.Errorf("broken=%v: the slot is free for 20 minutes and the run of another tree is never handed out", broken)
			}
		}
	})
}

// TestHeldDownOnce (Postgres): a claim that finds a dead family again
// does not write the runs it holds down already.
func TestHeldDownOnce(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	r := newDeadRig(t, e)
	top, mid, kids := r.between(450)
	r.die(top.Row.ID)
	r.spoil(slices.Min(kids)) // so the family does not end
	version := func() (v string) {
		r.clk.Advance(2 * time.Minute)
		r.other(0)
		var dead int64
		err := r.s.DB().QueryRow("SELECT dead_at, xmin::text FROM "+r.loc+"runs WHERE id = $1", string(mid)).Scan(&dead, &v)
		if err != nil || dead != math.MaxInt64 {
			t.Fatalf("the run between is not held down: %d, %v", dead, err)
		}
		return v
	}
	if first, again := version(), version(); first != again {
		t.Fatal("the next claim wrote the run between again")
	}
}

// TestAHoldLasts (Postgres): the saved state of a run between was written in another
// form, as an older release may, so the write that reads it writes it whole. The run is
// held down all the same.
func TestAHoldLasts(t *testing.T) {
	r := newDeadRig(t, enginetest.PostgresOnly(t))
	top, mid, kids := r.between(450)
	r.die(top.Row.ID)
	r.spoil(slices.Min(kids)) // so the family does not end
	const wider = "SET state = convert_to(convert_from(state, 'UTF8') || ' ', 'UTF8') WHERE id = $1"
	if _, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+r.loc+"runs "+wider, string(mid)); err != nil {
		t.Fatal(err)
	}
	r.other(0)
	var dead sql.NullInt64
	if err := r.s.DB().QueryRowContext(r.ctx, "SELECT dead_at FROM "+r.loc+"runs WHERE id = $1", string(mid)).Scan(&dead); err != nil {
		t.Fatal(err)
	}
	if dead.Int64 != math.MaxInt64 {
		t.Errorf("the run between is not held down: %v", dead)
	}
}

// TestOneSlotIsOfferedOnce (Postgres): the end of a holder frees one slot, and one of
// twenty waiters of its key is offered it, also under a plan that reads the first
// waiters once for each run.
func TestOneSlotIsOfferedOnce(t *testing.T) {
	r := newWakeRig(t, enginetest.PostgresOnly(t))
	h := r.holder("plan", times(20, "plan")...)
	s, err := sqlstore.Open(enginetest.PostgresPerRow(t), r.e.Dialect(), sqlstore.WithTablePrefix(r.loc))
	if err != nil {
		t.Fatal(err)
	}
	set := doneSettle
	set.Run = h.Row.ID
	if _, err := s.Backend().Settle(r.ctx, h.Lease, set); err != nil {
		t.Fatal(err)
	}
	var offered int
	if err := r.s.DB().QueryRowContext(r.ctx, "SELECT COUNT(*) FROM "+r.e.Table(r.loc, "runs")+" WHERE blocked IS NOT NULL AND claim_at IS NOT NULL").Scan(&offered); err != nil {
		t.Fatal(err)
	}
	if offered != 1 {
		t.Fatalf("%d waiters were offered the one slot, want 1", offered)
	}
}
