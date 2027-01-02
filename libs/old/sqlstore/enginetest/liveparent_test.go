package enginetest_test

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// stoppedByKid makes a parent of the flow "top" that stands changed because of its one
// child, of the flow "plan".
func (r *deadRig) stoppedByKid() (parent backend.NewRun, kid workflow.RunID) {
	r.t.Helper()
	parent = planRun()
	parent.Flow, parent.Key = "top", "top"
	r.add(parent)
	p := r.claim(1, "top")[0]
	r.called(p, "a#0", "top/a")
	nr := childRun(p, "a#0", "top/a", 0, 0)
	r.add(nr)
	c := r.claim(1, "plan")[0]
	if err := r.be.Put(r.ctx, c.Row.ID, c.Lease, journal.Record{Key: "card#0", ID: "card", Kind: journal.KindDo, Action: "x",
		Status: journal.StatusDone, Attempt: 1}); err != nil { // a run with no call cannot be resumed
		r.t.Fatal(err)
	}
	at := journal.Address{Instance: p.Begun.Instance, Attempt: p.Begun.Attempt, Key: "a#0"}
	r.settle(p, journal.Settlement{Status: journal.RunWaiting,
		Waits: []journal.Waiting{{Kind: journal.KindCall, Key: "a#0", Child: nr.Key, Signal: at.EndSignal()}}})
	r.settle(c, journal.Settlement{Status: journal.RunChanged, Err: &journal.SavedError{Msg: "other", Code: "changed"}})
	if s := r.status(parent.ID); s != journal.RunChanged {
		r.t.Fatalf("setting: the parent is %s, want changed", s)
	}
	return parent, nr.ID
}

// TestAWriteHoldsNoRowWhileAPauseKeepsItWaiting (Postgres): a transaction of the app has started a
// run of the parent's flow, and a pause of that flow waits for the app. A write to the
// changed child makes the parent live again, so it needs the pause lock of the parent's
// flow. It waits for that with no row locked: the app next starts a run under the
// parent's key, and would wait for the write, which waits for the pause, which waits for
// the app.
func TestAWriteHoldsNoRowWhileAPauseKeepsItWaiting(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	for what, write := range map[string]func(r *deadRig, kid workflow.RunID) error{
		"Resume": func(r *deadRig, kid workflow.RunID) error {
			_, err := r.be.Resume(r.ctx, kid)
			return err
		},
		"Reset": func(r *deadRig, kid workflow.RunID) error {
			lease, err := r.be.AcquireForOperator(r.ctx, kid)
			if err == nil {
				_, err = r.be.Reset(r.ctx, kid, lease, journal.ResetRequest{From: "card#0"})
			}
			return err
		},
		"Cancel": func(r *deadRig, kid workflow.RunID) error {
			_, err := r.be.Cancel(r.ctx, kid)
			return err
		},
		"CancelMatching": func(r *deadRig, kid workflow.RunID) error {
			_, _, err := r.be.CancelMatching(r.ctx, backend.RunQuery{Flow: "plan", Limit: 10})
			return err
		},
	} {
		t.Run(what, func(t *testing.T) {
			r := newDeadRig(t, e)
			parent, kid := r.stoppedByKid()
			before := enginetest.Deadlocks()

			app := holdRun(t, &r.rig, "") // no row, but the pause lock of a start
			first := planRun()
			first.Flow = "top"
			if _, err := r.be.StartTx(r.ctx, app.tx, first); err != nil {
				t.Fatal(err)
			}
			paused, wrote := make(chan error, 1), make(chan error, 1)
			go func() { paused <- r.be.SetPaused(r.ctx, backend.PauseTarget{Flow: "top"}, true) }()
			pause := app.waiter("the pause to wait for the open start", app.pid)
			go func() { wrote <- write(r, kid) }()
			until(t, r.ctx, "the write to wait for the pause, or to fail", func() bool {
				n := 0
				const q = "SELECT COUNT(*) FROM pg_stat_activity WHERE $1::int = ANY(pg_blocking_pids(pid))"
				return len(wrote) > 0 || r.s.DB().QueryRowContext(r.ctx, q, pause).Scan(&n) == nil && n > 0
			})
			if len(wrote) > 0 {
				t.Fatalf("setting: the write did not wait for the pause: %v", <-wrote)
			}

			app.free("the parent's row, while the write waits for the pause", parent.ID)
			app.free("the child's row, while the write waits for the pause", kid)
			again := planRun()
			again.Flow, again.Key = "top", parent.Key
			if cs, err := r.be.StartTx(r.ctx, app.tx, again); err != nil {
				t.Errorf("the app's second start: %v", err)
			} else if !cs[0].Existing {
				t.Error("setting: the second start made a run, want the parent")
			}
			if err := app.tx.Commit(); err != nil {
				t.Errorf("the app's commit: %v", err)
			}
			if err := <-paused; err != nil {
				t.Error(err)
			}
			if err := <-wrote; err != nil {
				t.Error(err)
			}
			if n := enginetest.Deadlocks() - before; n != 0 {
				t.Errorf("%d deadlocks, want none", n)
			}
			if s := r.status(parent.ID); s != journal.RunQueued {
				t.Errorf("the parent is %s, want queued", s)
			}
			if n := r.countRuns("flow = 'top' AND paused = 1"); n != 2 {
				t.Errorf("%d runs of the paused flow are marked, want both", n)
			}
		})
	}
}

// TestAPauseKeepsNoClaimFromTheEndOfTheDead (Postgres): a dead cancelled run has a child
// that stands changed because of one of its own 201 children. A claim cancels those in
// parts, which makes the child between live again, and a pause of that one's flow waits
// for an open transaction of the app. The claim gives the wait up after a moment, and does
// not wait for the app.
func TestAPauseKeepsNoClaimFromTheEndOfTheDead(t *testing.T) {
	var said bytes.Buffer // read only when no claim runs
	clk := clock.NewFake(time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC))
	r := &deadRig{newRig(t, limited(t, time.Minute), enginetest.PostgresOnly(t), clk, logged(&said))}
	top := r.running(nil)
	putChildCall(t, r.ctx, r.be, top, "c#0", journal.KindCall)
	nr := childRun(top, "c#0", "mid", 0, 0)
	nr.Flow = "mid"
	r.add(nr)
	mid := r.take(nr.ID)[0]
	r.spawn(mid, "m#0", 201, nil)
	at := journal.Address{Instance: mid.Begun.Instance, Attempt: mid.Begun.Attempt, Key: "m#0"}
	r.settle(mid, journal.Settlement{Status: journal.RunWaiting,
		Waits: []journal.Waiting{{Kind: journal.KindSpawn, Key: "m#0", Signal: at.GroupSignal()}}})
	r.settle(r.claim(1, "kids")[0], journal.Settlement{Status: journal.RunChanged, Err: &journal.SavedError{Msg: "other", Code: "changed"}})
	if s := r.status(nr.ID); s != journal.RunChanged {
		t.Fatalf("setting: the run between is %s, want changed", s)
	}
	r.die(top.Row.ID)

	app := holdRun(t, &r.rig, "")
	open := planRun()
	open.Flow = "mid"
	if _, err := r.be.StartTx(r.ctx, app.tx, open); err != nil {
		t.Fatal(err)
	}
	paused, claimed := make(chan error, 1), make(chan error, 1)
	go func() { paused <- r.be.SetPaused(r.ctx, backend.PauseTarget{Flow: "mid"}, true) }()
	app.waiter("the pause to wait for the open start", app.pid)
	go func() {
		_, _, err := r.be.Claim(r.ctx, claimBy("n2", time.Minute, 0, "else"))
		claimed <- err
	}()
	select {
	case err := <-claimed:
		if err != nil {
			t.Error(err)
		}
		if !strings.Contains(said.String(), "lock timeout") {
			t.Errorf("setting: no write of the claim met the pause; the store said %q", said.String())
		}
	case <-time.After(15 * time.Second): // it would wait for half of the minute
		t.Error("the claim waits for the app's transaction")
		defer func() { <-claimed }()
	}
	if err := app.tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-paused; err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20 && r.status(top.Row.ID) != journal.RunCancelled; i++ { // what it put off is found again after a while
		r.clk.Advance(2 * time.Minute)
		r.other(0)
	}
	if s := r.status(top.Row.ID); s != journal.RunCancelled {
		t.Errorf("the dead run is %s, want cancelled", s)
	}
}
