package enginetest_test

import (
	"context"
	"errors"
	"math"
	"os"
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

// wakeRig drives claims and admissions of runs that name two limit keys: the
// shared key "ws" (cap 1) and one of their own.
type wakeRig struct {
	t   *testing.T
	ctx context.Context
	e   enginetest.Engine
	loc string
	s   *sqlstore.Store
	be  *sqlstore.Backend
}

func newWakeRig(t *testing.T, e enginetest.Engine, opts ...sqlstore.Option) *wakeRig {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	loc := e.Loc(t)
	s := e.Open(t, loc, opts...)
	return &wakeRig{t: t, ctx: ctx, e: e, loc: loc, s: s, be: s.Backend()}
}

func (r *wakeRig) create(flow string) workflow.RunID {
	r.t.Helper()
	nr := planRun()
	nr.Flow = flow
	if _, err := r.be.Create(r.ctx, nr); err != nil {
		r.t.Fatal(err)
	}
	return nr.ID
}

// claim claims up to n runs of the flows.
func (r *wakeRig) claim(n int, flows ...string) []backend.Claimed {
	r.t.Helper()
	req := planClaim(n)
	req.Flows = map[string]backend.ServedFlow{}
	for _, f := range flows {
		req.Flows[f] = backend.ServedFlow{Versions: []backend.ServedVersion{{Version: 1}}}
	}
	cs, _, err := r.be.Claim(r.ctx, req)
	if err != nil {
		r.t.Fatal(err)
	}
	return cs
}

func (r *wakeRig) admit(c backend.Claimed, keys ...string) bool {
	r.t.Helper()
	a := backend.Admission{Run: c.Row.ID, Lease: c.Lease}
	for _, k := range keys {
		a.Keys = append(a.Keys, journal.LimitKey{Key: k, Max: 1})
	}
	ok, _, err := r.be.Admit(r.ctx, a)
	if err != nil {
		r.t.Fatal(err)
	}
	return ok
}

func (r *wakeRig) settle(c backend.Claimed, s journal.Settlement) {
	r.t.Helper()
	s.Run = c.Row.ID
	if _, err := r.be.Settle(r.ctx, c.Lease, s); err != nil {
		r.t.Fatal(err)
	}
}

// holder makes a run of flow that holds "ws", then n waiters of flows[i%len]
// in order, refused for "ws".
func (r *wakeRig) holder(flow string, waiters ...string) backend.Claimed {
	r.t.Helper()
	r.create(flow)
	h := r.claim(1, flow)
	if len(h) != 1 || !r.admit(h[0], "ws") {
		r.t.Fatal("the holder was not admitted")
	}
	for _, f := range waiters {
		r.create(f)
		time.Sleep(time.Millisecond) // due in this order
		cs := r.claim(1, f)
		if len(cs) != 1 || r.admit(cs[0], "ws") {
			r.t.Fatalf("a waiter of %s: %d claimed, or admitted beside the holder", f, len(cs))
		}
	}
	return h[0]
}

func times(n int, flow string) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = flow
	}
	return out
}

var doneSettle = journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)}

// TestRefusedWaiterPassesTheWakeOn (design 6.8): twenty waiters of a key all
// belong to a tenant whose own limit admits none, and one behind them does
// not. When the key's slot is freed, each woken waiter that is refused on its
// tenant's key, admitted without the shared one, given back without an
// admission, or failed before one, passes the wake on, until the last waiter runs.
func TestRefusedWaiterPassesTheWakeOn(t *testing.T) {
	leaves := map[string]func(r *wakeRig, c backend.Claimed){
		"refused on its second key": func(r *wakeRig, c backend.Claimed) {
			if r.admit(c, "ws", "stopped") {
				r.t.Fatal("a run was admitted under a cap of 0")
			}
		},
		"names the key no more": func(r *wakeRig, c backend.Claimed) {
			if r.admit(c, "stopped") {
				r.t.Fatal("a run was admitted under a cap of 0")
			}
		},
		"admitted without the key": func(r *wakeRig, c backend.Claimed) { // and runs on
			if !r.admit(c, "own:"+string(c.Row.ID)) {
				r.t.Fatal("a run was refused on a key of its own")
			}
		},
		"given back for later": func(r *wakeRig, c backend.Claimed) {
			r.settle(c, journal.Settlement{Abandon: true, DueAt: time.Now().Add(time.Hour)})
		},
		"failed before its admission": func(r *wakeRig, c backend.Claimed) {
			r.settle(c, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}})
		},
	}
	each(t, func(t *testing.T, e enginetest.Engine) {
		for name, leave := range leaves {
			t.Run(name, func(t *testing.T) {
				r := newWakeRig(t, e)
				if err := r.be.SetLimit(r.ctx, "stopped", backend.MaxRuns(0)); err != nil {
					t.Fatal(err)
				}
				h := r.holder("plan", append(times(20, "plan"), "plan")...)
				page, err := r.be.Query(r.ctx, backend.RunQuery{Flow: "plan", Statuses: []workflow.RunStatus{journal.RunQueued}})
				if err != nil {
					t.Fatal(err)
				}
				last := page.Runs[0]
				for _, x := range page.Runs {
					if x.DueAt.After(last.DueAt) {
						last = x
					}
				}
				r.settle(h, doneSettle)
				for range 40 {
					cs := r.claim(100, "plan")
					if len(cs) == 0 {
						break
					}
					for _, c := range cs {
						if c.Row.ID == last.ID {
							if !r.admit(c, "ws") {
								t.Fatal("the last waiter was refused beside a free slot")
							}
							return
						}
						leave(r, c)
					}
				}
				t.Fatal("the last waiter was never claimable beside a free slot")
			})
		}
	})
}

// TestUnservedWaitersHideNoOther (design 6.8): waiters no live worker serves
// stand first in line for a key; a freed slot still reaches the waiter behind
// them that a worker does serve.
func TestUnservedWaitersHideNoOther(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newWakeRig(t, e)
		h := r.holder("plan", append(times(20, "front"), "behind")...)
		r.settle(h, doneSettle)
		cs := r.claim(10, "behind")
		if len(cs) != 1 || !r.admit(cs[0], "ws") {
			t.Fatalf("claimed %d runs, want the waiter behind, admitted", len(cs))
		}
	})
}

// TestUnpauseRacesTheEndOfAHolder (Postgres; design 6.8): an unpause judges
// the waiters it covers while the run that holds their key, of another flow,
// ends. Whichever commits first, a waiter is claimable after both. A trigger
// holds the unpause's judging statement open for a second.
func TestUnpauseRacesTheEndOfAHolder(t *testing.T) {
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
	r := newWakeRig(t, enginetest.Postgres(dsn))
	h := r.holder("other", "plan", "plan")
	if err := r.be.SetPaused(r.ctx, backend.PauseTarget{Flow: "plan"}, true); err != nil {
		t.Fatal(err)
	}
	table := runsTable(r.e, r.loc)
	for _, q := range []string{
		"CREATE FUNCTION " + r.loc + "slow() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(0.5); RETURN NEW; END $$",
		"CREATE TRIGGER slow BEFORE UPDATE OF claim_at ON " + table + " FOR EACH ROW WHEN (NEW.flow = 'plan' AND OLD.paused = 0) EXECUTE FUNCTION " + r.loc + "slow()",
	} {
		if _, err := r.s.DB().ExecContext(r.ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		_, _ = r.s.DB().ExecContext(context.Background(), "DROP FUNCTION IF EXISTS "+r.loc+"slow() CASCADE")
	})
	unpaused := make(chan error, 1)
	go func() { unpaused <- r.be.SetPaused(r.ctx, backend.PauseTarget{Flow: "plan"}, false) }()
	until(t, r.ctx, "the unpause to judge its waiters", func() bool {
		var n int
		err := r.s.DB().QueryRowContext(r.ctx, "SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event = 'PgSleep' AND query LIKE '%"+table+"%'").Scan(&n)
		return err == nil && n > 0
	})
	r.settle(h, doneSettle)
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
	each(t, func(t *testing.T, e enginetest.Engine) {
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

// TestWaitersWritesTakeOneLockOrder (Postgres; design 6.5, 6.8): while runs
// start, are admitted and end under a key without pause, others that wait for
// the key are cancelled all at once, and more are signalled and cancelled one
// by one. No write is aborted for a deadlock, and every cancel is done.
func TestWaitersWritesTakeOneLockOrder(t *testing.T) {
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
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
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := range loops {
		flow := "busy" + strconv.Itoa(i)
		wg.Go(func() {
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
					}
				}
			}
		})
	}
	time.Sleep(100 * time.Millisecond) // the loops are under way: the cancels meet every step of theirs
	if n, _, err := r.be.CancelMatching(ctx, backend.RunQuery{Flow: "bulk"}); err != nil || n != 60 {
		t.Errorf("cancelled %d of 60 waiters: %v", n, err)
	}
	for i, row := range page.Runs {
		if _, err := r.be.Deliver(ctx, row.ID, journal.Record{ID: "go", DeliveryID: strconv.Itoa(i), Output: []byte(`1`), Codec: "json"}); err != nil {
			t.Errorf("signal: %v", err)
		}
		if _, err := r.be.Cancel(ctx, row.ID); err != nil {
			t.Errorf("cancel: %v", err)
		}
	}
	close(stop)
	wg.Wait()
	if got := enginetest.Deadlocks() - before; got != 0 {
		t.Fatalf("%d deadlocks between a freed slot and the writes of its waiters", got)
	}
}

// TestPassedOverWaiterIsWokenLater (Postgres; design 6.8): the only waiter of
// a key is held by another write when the slot is freed, and that write rolls
// back, so it never wakes the key itself. The holder's end does not wait for
// it, and a later claim takes the waiter.
func TestPassedOverWaiterIsWokenLater(t *testing.T) {
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
	r := newWakeRig(t, enginetest.Postgres(dsn))
	h := r.holder("other", "plan")
	tx, err := r.s.DB().BeginTx(r.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(r.ctx, "SELECT id FROM "+runsTable(r.e, r.loc)+" WHERE flow = 'plan' FOR UPDATE"); err != nil {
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

// TestUnreadableWaitersHideNoOther (design 6.4, 6.8): the first twelve waiters
// of a key cannot be read; the healthy one behind them gets the freed slot.
func TestUnreadableWaitersHideNoOther(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newWakeRig(t, e)
		h := r.holder("other", append(times(12, "plan"), "plan")...)
		table := runsTable(e, r.loc)
		q := "UPDATE " + table + " SET state = " + ph(e, 1) + " WHERE flow = 'plan' AND wake_at < (SELECT MAX(wake_at) FROM " + table + " WHERE flow = 'plan')"
		if _, err := r.s.DB().ExecContext(r.ctx, q, []byte("not json")); err != nil {
			t.Fatal(err)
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
	each(t, func(t *testing.T, e enginetest.Engine) {
		clk := clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC))
		r := newWakeRig(t, e, sqlstore.WithClock(clk))
		h := r.holder("other", "plan", "plan")
		r.settle(h, doneSettle)
		dead := r.claim(10, "plan")
		if len(dead) != 1 {
			t.Fatalf("a claim took %d waiters for one slot", len(dead))
		}
		q := "UPDATE " + runsTable(e, r.loc) + " SET state = " + ph(e, 1) + " WHERE id = " + ph(e, 2)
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
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
	r := newWakeRig(t, enginetest.Postgres(dsn))
	r.holder("other", "plan", "plan")
	table := runsTable(r.e, r.loc)
	for _, q := range []string{ // the offer takes a second
		"CREATE FUNCTION " + r.loc + "slow() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(1); RETURN NEW; END $$",
		"CREATE TRIGGER slow BEFORE UPDATE OF claim_at ON " + table + " FOR EACH ROW WHEN (NEW.flow = 'plan' AND OLD.claim_at IS NULL AND NEW.blocked IS NOT NULL) EXECUTE FUNCTION " + r.loc + "slow()",
	} {
		if _, err := r.s.DB().ExecContext(r.ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		_, _ = r.s.DB().ExecContext(context.Background(), "DROP FUNCTION IF EXISTS "+r.loc+"slow() CASCADE")
	})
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
	until(t, r.ctx, "the offer", func() bool {
		var n int
		err := r.s.DB().QueryRowContext(r.ctx, "SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event = 'PgSleep' AND query LIKE '%"+table+"%'").Scan(&n)
		return err == nil && n > 0
	})
	_ = tx.Rollback()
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
	each(t, func(t *testing.T, e enginetest.Engine) {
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
		q := "UPDATE " + runsTable(e, r.loc) + " SET state = " + ph(e, 1) + " WHERE id = " + ph(e, 2)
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
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
	r := newWakeRig(t, enginetest.Postgres(dsn))
	r.holder("other", times(400, "plan")...)
	if err := r.be.SetLimit(r.ctx, "ws", backend.NoLimit); err != nil {
		t.Fatal(err)
	}
	cs := r.claim(1, "plan")
	if len(cs) != 1 || !r.admit(cs[0], "ws") {
		t.Fatalf("a claim took %d waiters, want 1, admitted under no limit", len(cs))
	}
	var n int
	q := "SELECT COUNT(*) FROM " + runsTable(r.e, r.loc) + " WHERE blocked IS NOT NULL AND xmin = (SELECT xmin FROM " + runsTable(r.e, r.loc) + " WHERE id = $1)"
	if err := r.s.DB().QueryRowContext(r.ctx, q, string(cs[0].Row.ID)).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("one admission wrote to %d waiters, want the 1 it made due", n)
	}
}

// TestHeldDownRunsTakeNoWake (design 6.8, 6.9): the runs between a dead one and
// the runs below it wait for a slot of a key, and stay held down, since one below
// them cannot be read. The freed slot goes to the run of another tree.
func TestHeldDownRunsTakeNoWake(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		for _, broken := range []bool{false, true} {
			r := newDeadRig(t, e)
			claim := func(n int, flow string) []backend.Claimed {
				req := planClaim(n)
				req.Flows = map[string]backend.ServedFlow{flow: planClaim(1).Flows["plan"]}
				cs, _, err := r.be.Claim(r.ctx, req)
				if err != nil {
					t.Fatal(err)
				}
				return cs
			}
			admit := func(c backend.Claimed) bool {
				ok, _, err := r.be.Admit(r.ctx, backend.Admission{Run: c.Row.ID, Lease: c.Lease, Keys: []journal.LimitKey{{Key: "ws", Max: 1, ReleaseWhileWaiting: true}}})
				if err != nil {
					t.Fatal(err)
				}
				return ok
			}
			holder := r.running(nil)
			if !admit(holder) {
				t.Fatal("holder")
			}
			if _, err := r.be.Renew(r.ctx, holder.Row.ID, holder.Lease, 24*time.Hour); err != nil {
				t.Fatal(err)
			}
			top := r.running(nil)
			mids := r.spawn(top, "m#0", 12, func(k *backend.NewRun) { k.Flow = "mid" })
			got := claim(100, "mid")
			var kids []workflow.RunID
			for _, c := range got {
				kids = append(kids, r.spawn(c, "k#0", 20, nil)...)
				if _, err := r.be.Settle(r.ctx, c.Lease, journal.Settlement{Run: c.Row.ID, Status: journal.RunWaiting}); err != nil {
					t.Fatal(err)
				}
			}
			for _, id := range mids {
				if _, err := r.be.Deliver(r.ctx, id, journal.Record{ID: "go"}); err != nil {
					t.Fatal(err)
				}
			}
			for _, c := range claim(100, "mid") {
				if admit(c) {
					t.Fatal("admitted")
				}
			}
			r.clk.Advance(time.Second)
			out := planRun()
			out.Flow = "mid"
			if _, err := r.be.Create(r.ctx, out); err != nil {
				t.Fatal(err)
			}
			if cs := claim(5, "mid"); len(cs) != 1 || admit(cs[0]) {
				t.Fatal("the outsider")
			}
			r.die(top.Row.ID)
			if broken {
				if _, err := r.s.DB().Exec("UPDATE "+runsTable(e, r.loc)+" SET state = "+ph(e, 1)+" WHERE id = "+ph(e, 2), []byte("{"), string(slices.Max(kids))); err != nil {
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
			taken := 0
			for range 10 {
				r.clk.Advance(2 * time.Minute)
				for _, c := range claim(5, "mid") {
					if c.Row.ID == out.ID {
						taken++
					}
				}
				if taken > 0 {
					break
				}
			}
			if taken == 0 {
				t.Errorf("broken=%v: the slot is free for 20 minutes and the run of another tree is never handed out", broken)
			}
		}
	})
}

// TestHeldDownOnce (Postgres; design 6.9): a claim that finds a dead family again
// does not write the runs it holds down already.
func TestHeldDownOnce(t *testing.T) {
	e := pgOnly(t)
	r := newDeadRig(t, e)
	top, mid, kids := r.between(450)
	r.die(top.Row.ID)
	if _, err := r.s.DB().Exec("UPDATE "+r.loc+"runs SET state = $1 WHERE id = $2", []byte("{"), string(slices.Min(kids))); err != nil { // in the first part, so the family stays large
		t.Fatal(err)
	}
	version := func() (v string) {
		r.clk.Advance(2 * time.Minute)
		r.other(0)
		var dead int64
		if err := r.s.DB().QueryRow("SELECT dead_at, xmin::text FROM "+r.loc+"runs WHERE id = $1", string(mid)).Scan(&dead, &v); err != nil || dead != math.MaxInt64 {
			t.Fatalf("the run between is not held down: %d, %v", dead, err)
		}
		return v
	}
	if first, again := version(), version(); first != again {
		t.Fatal("the next claim wrote the run between again")
	}
}
