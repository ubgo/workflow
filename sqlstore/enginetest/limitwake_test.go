package enginetest_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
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

func newWakeRig(t *testing.T, e enginetest.Engine) *wakeRig {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	loc := e.Loc(t)
	s := e.Open(t, loc)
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
func (r *wakeRig) claim(n int, flows ...string) []engine.Claimed {
	r.t.Helper()
	req := planClaim(n)
	req.Flows = map[string]engine.ServedFlow{}
	for _, f := range flows {
		req.Flows[f] = engine.ServedFlow{Versions: []engine.ServedVersion{{Version: 1}}}
	}
	cs, _, err := r.be.Claim(r.ctx, req)
	if err != nil {
		r.t.Fatal(err)
	}
	return cs
}

func (r *wakeRig) admit(c engine.Claimed, keys ...string) bool {
	r.t.Helper()
	a := engine.Admission{Run: c.Row.ID, Lease: c.Lease}
	for _, k := range keys {
		a.Keys = append(a.Keys, journal.LimitKey{Key: k, Max: 1})
	}
	ok, _, err := r.be.Admit(r.ctx, a)
	if err != nil {
		r.t.Fatal(err)
	}
	return ok
}

func (r *wakeRig) settle(c engine.Claimed, s journal.Settlement) {
	r.t.Helper()
	s.Run = c.Row.ID
	if _, err := r.be.Settle(r.ctx, c.Lease, s); err != nil {
		r.t.Fatal(err)
	}
}

// holder makes a run of flow that holds "ws", then n waiters of flows[i%len]
// in order, refused for "ws".
func (r *wakeRig) holder(flow string, waiters ...string) engine.Claimed {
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
	leaves := map[string]func(r *wakeRig, c engine.Claimed){
		"refused on its second key": func(r *wakeRig, c engine.Claimed) {
			if r.admit(c, "ws", "stopped") {
				r.t.Fatal("a run was admitted under a cap of 0")
			}
		},
		"names the key no more": func(r *wakeRig, c engine.Claimed) {
			if r.admit(c, "stopped") {
				r.t.Fatal("a run was admitted under a cap of 0")
			}
		},
		"admitted without the key": func(r *wakeRig, c engine.Claimed) { // and runs on
			if !r.admit(c, "own:"+string(c.Row.ID)) {
				r.t.Fatal("a run was refused on a key of its own")
			}
		},
		"given back for later": func(r *wakeRig, c engine.Claimed) {
			r.settle(c, journal.Settlement{Abandon: true, DueAt: time.Now().Add(time.Hour)})
		},
		"failed before its admission": func(r *wakeRig, c engine.Claimed) {
			r.settle(c, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}})
		},
	}
	each(t, func(t *testing.T, e enginetest.Engine) {
		for name, leave := range leaves {
			t.Run(name, func(t *testing.T) {
				r := newWakeRig(t, e)
				if err := r.be.SetLimit(r.ctx, "stopped", engine.Max(0)); err != nil {
					t.Fatal(err)
				}
				h := r.holder("plan", append(times(20, "plan"), "plan")...)
				page, err := r.be.Query(r.ctx, engine.RunQuery{Flow: "plan", Statuses: []workflow.RunStatus{journal.RunQueued}})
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
	if err := r.be.SetPaused(r.ctx, engine.PauseTarget{Flow: "plan"}, true); err != nil {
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
	go func() { unpaused <- r.be.SetPaused(r.ctx, engine.PauseTarget{Flow: "plan"}, false) }()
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
