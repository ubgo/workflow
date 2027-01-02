package enginetest_test

import (
	"database/sql"
	"fmt"
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// When a claim may take a run is written once in Go, for the save of a run, and
// again in the statements that change many runs without loading them (claimtime.go).
// These tests put runs into every state such a statement may meet, let it write
// claim_at, and compare that with the claim_at a save of the same run writes.
//
// One thing they cannot see: the write that offers slots also takes back an offer
// from a waiter that is due too early, so a form that is wrong in that way alone is
// put right in the same transaction.

// claimTimeRig is a store on a clock that stands still, and its tables.
type claimTimeRig struct {
	rig
	runs, limits string
	seq          int
	due, not     int // claim times compared: how many were a time, and how many none
}

func newClaimTimeRig(t *testing.T, e enginetest.Engine) *claimTimeRig {
	clk := clock.NewFake(time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC))
	r := newRig(t, limited(t, 2*time.Minute), e, clk)
	return &claimTimeRig{rig: r, runs: e.Table(r.loc, "runs"), limits: e.Table(r.loc, "limits")}
}

func (r *claimTimeRig) must(what string, err error) {
	r.t.Helper()
	if err != nil {
		r.t.Fatalf("%s: %v", what, err)
	}
}

// set writes columns of a run as they are given.
func (r *claimTimeRig) set(id workflow.RunID, cols string) {
	r.t.Helper()
	_, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+r.runs+" SET "+cols+" WHERE id = '"+string(id)+"'")
	r.must("set "+cols, err)
}

// unknown is a claim_at that no rule gives: a statement that leaves it did not write.
const unknown = 7

// claimAt reads a run's claim_at, 0 for none, and puts unknown in its place.
func (r *claimTimeRig) claimAt(id workflow.RunID) int64 {
	r.t.Helper()
	var at sql.NullInt64
	r.must("read claim_at", r.s.DB().QueryRowContext(r.ctx, "SELECT claim_at FROM "+r.runs+" WHERE id = '"+string(id)+"'").Scan(&at))
	r.set(id, "claim_at = "+strconv.Itoa(unknown))
	return at.Int64
}

// same compares what a statement wrote with what the save of the run wrote.
func (r *claimTimeRig) same(form, run string, got, want int64) {
	r.t.Helper()
	switch {
	case want == unknown:
		r.t.Errorf("%s: the save did not write claim_at", run)
	case got == unknown:
		r.t.Errorf("%s: %s did not write claim_at", run, form)
	case got != want:
		r.t.Errorf("%s: %s gives claim_at %d, a save %d", run, form, got, want)
	case got == 0:
		r.not++
	default:
		r.due++
	}
}

// both fails the test when the runs compared were all alike.
func (r *claimTimeRig) both() {
	r.t.Helper()
	if r.due == 0 || r.not == 0 {
		r.t.Errorf("%d claim times and %d without one were compared: want some of each", r.due, r.not)
	}
}

// saved writes a run that is not running through the journal, unchanged but for its
// token, and answers the claim_at that write gives: an operator takes it and gives
// it back.
func (r *claimTimeRig) saved(id workflow.RunID) int64 {
	r.t.Helper()
	lease, err := r.be.AcquireForOperator(r.ctx, id)
	r.must("acquire", err)
	r.set(id, "claim_at = "+strconv.Itoa(unknown))
	_, err = r.be.Settle(r.ctx, lease, journal.Settlement{Run: id, Abandon: true})
	r.must("give back", err)
	return r.claimAt(id)
}

// savedRunning is saved for a running run: it keeps a signal nobody waits for.
func (r *claimTimeRig) savedRunning(id workflow.RunID) int64 {
	r.t.Helper()
	r.seq++
	_, err := r.be.Deliver(r.ctx, id, journal.Record{ID: "note", DeliveryID: strconv.Itoa(r.seq), Output: []byte(`1`), Codec: "json"})
	r.must("deliver", err)
	return r.claimAt(id)
}

// timedRun is one run of the table: how it came to its state, and what holds it back.
type timedRun struct {
	name     string
	flow     string
	kind     string
	operator bool   // an operator holds it
	key      string // the full key it waits for; "" none
	recheck  time.Duration
	heldDown bool // for the end of a dead run above it

	id    workflow.RunID
	lease journal.Lease // of a running one
	saved int64         // the claim_at a save writes
}

func (c *timedRun) running() bool {
	return c.kind == "running" || c.kind == "asked" || c.kind == "inline"
}

// timedRuns are the sensible mixes for a flow. The ones a claim must begin come
// first: then no other run of the flow is due.
func timedRuns(flow string) (out []*timedRun) {
	for _, kind := range []string{"running", "asked", "inline"} {
		out = append(out, &timedRun{flow: flow, kind: kind})
	}
	for _, kind := range []string{"parked", "parked until", "due", "due soon", "due later"} {
		rechecks := []time.Duration{0, -time.Hour, 6 * time.Hour} // none, over, later than any wake
		if kind == "parked" || kind == "parked until" {
			rechecks = nil // such a run waits for no key
		}
		for _, operator := range []bool{false, true} {
			for _, down := range []bool{false, true} {
				c := timedRun{flow: flow, kind: kind, operator: operator, heldDown: down}
				out = append(out, &c)
				for _, d := range rechecks {
					w := c
					w.key, w.recheck = fmt.Sprintf("%s/%s/%v/%v/%v", flow, kind, operator, down, d), d
					out = append(out, &w)
				}
			}
		}
	}
	for _, c := range out {
		c.name = fmt.Sprintf("%s run of flow %s (operator %v, held down %v, key %q, recheck in %v)",
			c.kind, flow, c.operator, c.heldDown, c.key, c.recheck)
	}
	return out
}

// make brings a run into its state.
func (r *claimTimeRig) make(c *timedRun) {
	r.t.Helper()
	nr := queuedRun(c.flow, "sha256")
	c.id = nr.ID
	now := r.clk.Now()
	switch c.kind {
	case "due soon": // before an operator's lease ends
		nr.DueAt = now.Add(time.Minute)
	case "due later":
		nr.DueAt = now.Add(3 * time.Hour)
	}
	_, err := r.be.Create(r.ctx, nr)
	r.must("create", err)
	if c.running() || c.kind == "parked" || c.kind == "parked until" {
		c.lease = r.claimed(c)
	}
	switch c.kind {
	case "asked":
		_, err := r.be.Cancel(r.ctx, c.id)
		r.must("cancel", err)
	case "inline": // a pass that no lease ends
		r.set(c.id, "lease_until = 0")
	case "parked":
		_, err := r.be.Settle(r.ctx, c.lease, journal.Settlement{Run: c.id, Status: journal.RunWaiting})
		r.must("park", err)
	case "parked until":
		_, err := r.be.Settle(r.ctx, c.lease, journal.Settlement{Run: c.id, Status: journal.RunWaiting, DueAt: now.Add(3 * time.Hour)})
		r.must("park", err)
	}
}

// claimed claims the run, the only one of its flow that is due.
func (r *claimTimeRig) claimed(c *timedRun) journal.Lease {
	r.t.Helper()
	cs, _, err := r.be.Claim(r.ctx, claimOf(c.flow, 2))
	r.must("claim", err)
	if len(cs) != 1 || cs[0].Row.ID != c.id {
		r.t.Fatalf("%s: a claim took %d runs, want this one", c.name, len(cs))
	}
	return cs[0].Lease
}

// holdBack writes what holds the run back into its row, and saves the run.
func (r *claimTimeRig) holdBack(c *timedRun) {
	r.t.Helper()
	if c.heldDown {
		r.set(c.id, "dead_at = "+strconv.FormatInt(math.MaxInt64, 10))
	}
	if c.key != "" {
		r.must("set limit", r.be.SetLimit(r.ctx, c.key, backend.MaxRuns(1)))
		_, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+r.limits+" SET held = 1 WHERE lkey = '"+c.key+"'")
		r.must("fill the key", err)
		recheck := "NULL"
		if c.recheck != 0 {
			recheck = strconv.FormatInt(r.clk.Now().Add(c.recheck).UnixNano(), 10)
		}
		r.set(c.id, "blocked = (SELECT key_hash FROM "+r.limits+" WHERE lkey = '"+c.key+"'), recheck_at = "+recheck)
	}
	r.set(c.id, "claim_at = "+strconv.Itoa(unknown))
	switch {
	case c.running():
		c.saved = r.savedRunning(c.id)
	case c.operator: // the operator's lease is on the row from here on
		_, err := r.be.AcquireForOperator(r.ctx, c.id)
		r.must("acquire", err)
		c.saved = r.claimAt(c.id)
	default:
		c.saved = r.saved(c.id)
	}
}

// TestClaimTimeFormsAgree: a pause, an unpause, a renewal and an offer of a slot
// write the claim_at that a save of the run writes.
func TestClaimTimeFormsAgree(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		t.Parallel()
		r := newClaimTimeRig(t, e)
		open, paused := timedRuns("open"), timedRuns("paused")
		all := append(append([]*timedRun{}, open...), paused...)
		for _, c := range all {
			r.make(c)
		}
		r.must("pause", r.be.SetPaused(r.ctx, backend.PauseTarget{Flow: "paused"}, true))
		for _, c := range all {
			r.holdBack(c)
		}

		// A pause writes only a run whose mark is wrong, so each has the wrong one first.
		_, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+r.runs+" SET paused = 1 - paused")
		r.must("turn the marks", err)
		r.must("unpause", r.be.SetPaused(r.ctx, backend.PauseTarget{Flow: "open"}, false))
		r.must("pause", r.be.SetPaused(r.ctx, backend.PauseTarget{Flow: "paused"}, true))
		for _, c := range all {
			r.same("a pause", c.name, r.claimAt(c.id), c.saved)
		}

		for _, c := range all {
			if c.kind != "running" && c.kind != "asked" {
				continue
			}
			_, err := r.be.Renew(r.ctx, c.id, c.lease, 2*time.Minute)
			r.must("renew", err)
			got := r.claimAt(c.id)
			r.same("a renewal", c.name, got, r.savedRunning(c.id))
		}

		for _, c := range open {
			if c.key != "" && !c.operator && !c.heldDown { // the waiters a slot is offered to
				r.offers(c)
			}
		}
		r.both()
	})
}

// offers compares the three writes of an offer for the waiter c of a full key.
func (r *claimTimeRig) offers(c *timedRun) {
	r.t.Helper()
	r.set(c.id, "claim_at = wake_at") // as one that was offered a slot
	r.must("set limit", r.be.SetLimit(r.ctx, c.key, backend.MaxRuns(1)))
	r.same("an offer taken back", c.name, r.claimAt(c.id), c.saved)

	r.set(c.id, "outside = 1") // a second slot, which a holder outside the engine has
	r.must("set limit", r.be.SetLimit(r.ctx, c.key, backend.MaxRuns(2)))
	r.same("an offer of a slot held outside", c.name, r.claimAt(c.id), c.saved)

	r.set(c.id, "outside = 0")
	r.must("set limit", r.be.SetLimit(r.ctx, c.key, backend.MaxRuns(2)))
	got := r.claimAt(c.id)
	r.set(c.id, "blocked = NULL, recheck_at = NULL") // offered a slot, it is due as one that waits for none
	r.same("an offer", c.name, got, r.saved(c.id))
}

// TestClaimTimeOfARunSetAside: a refused admission sets the due run beside it aside
// with the claim_at that a save of that run writes, for each time to ask again: one
// given with the refusal, and the end of the run's own timeout.
func TestClaimTimeOfARunSetAside(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		t.Parallel()
		r := newClaimTimeRig(t, e)
		for i, ask := range []struct{ recheck, timeout time.Duration }{
			{}, {recheck: -2 * time.Hour}, {recheck: 3 * time.Hour}, // none, before the runs were due, later
			{timeout: 30 * time.Minute}, {timeout: 3 * time.Hour}, {timeout: math.MaxInt64}, // over, still to come, past what a column holds
			{recheck: 3 * time.Hour, timeout: 2 * time.Hour}, {recheck: time.Hour, timeout: 5 * time.Hour}, // the one first, then the other
		} {
			flow, key := "aside-"+strconv.Itoa(i), "full-"+strconv.Itoa(i)
			name := fmt.Sprintf("a run set aside, recheck in %v, timeout %v", ask.recheck, ask.timeout)
			limit := []journal.LimitKey{{Key: key, Max: 1}}
			r.must("set limit", r.be.SetLimit(r.ctx, key, backend.MaxRuns(0)))
			var ids []workflow.RunID
			for range 2 {
				nr := queuedRun(flow, "sha256")
				nr.Limits = limit
				_, err := r.be.Create(r.ctx, nr)
				r.must("create", err)
				ids = append(ids, nr.ID)
				r.clk.Advance(time.Minute) // each has a time of its own
			}
			r.clk.Advance(time.Hour)
			cs, _, err := r.be.Claim(r.ctx, claimOf(flow, 1))
			if err != nil || len(cs) != 1 {
				t.Fatalf("claim: %d runs, %v", len(cs), err)
			}
			beside := ids[0]
			if cs[0].Row.ID == beside {
				beside = ids[1]
			}
			a := backend.Admission{Run: cs[0].Row.ID, Lease: cs[0].Lease, Keys: limit, Timeout: ask.timeout}
			if ask.recheck != 0 {
				a.RecheckAt = r.clk.Now().Add(ask.recheck)
			}
			if ok, _, err := r.be.Admit(r.ctx, a); err != nil || ok {
				t.Fatalf("admitted %v, %v; want a refusal", ok, err)
			}
			var waits bool
			q := "SELECT blocked IS NOT NULL FROM " + r.runs + " WHERE id = '" + string(beside) + "'"
			r.must("read blocked", r.s.DB().QueryRowContext(r.ctx, q).Scan(&waits))
			if !waits {
				t.Fatalf("%s: it does not wait for the key", name)
			}
			v, err := r.be.View(r.ctx, beside)
			r.must("view", err)
			want := a.AskAgainAt(v.TimeoutFrom)
			got := r.claimAt(beside)
			due, at := v.DueAt.UnixNano(), want.UnixNano()
			if at <= due { // its due time itself would say that it was offered a slot
				at = due - 1
			}
			if !want.IsZero() && ask.timeout != math.MaxInt64 && got != at {
				t.Errorf("%s: claim_at is %d, want %d: it may ask again at %v, and was due at %v", name, got, at, want, v.DueAt)
			}
			r.same("the refusal", name, got, r.saved(beside))
		}
		r.both()
	})
}
