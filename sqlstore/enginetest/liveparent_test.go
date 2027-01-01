package enginetest_test

import (
	"testing"

	"github.com/ubgo/workflow"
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
	at := journal.Address{Instance: p.Begun.Instance, Attempt: p.Begun.Attempt, Key: "a#0"}
	r.settle(p, journal.Settlement{Status: journal.RunWaiting,
		Waits: []journal.Waiting{{Kind: journal.KindCall, Key: "a#0", Child: nr.Key, Signal: at.EndSignal()}}})
	r.settle(c, journal.Settlement{Status: journal.RunChanged, Err: &journal.SavedError{Msg: "other", Code: "changed"}})
	if s := r.status(parent.ID); s != journal.RunChanged {
		r.t.Fatalf("setting: the parent is %s, want changed", s)
	}
	return parent, nr.ID
}

// TestAParentThatGoesOnWaitsForNoPause (Postgres): a transaction of the app has started a
// run of the parent's flow, and a pause of that flow waits for the app. A write to the
// changed child makes the parent live again, so it needs the pause lock of the parent's
// flow. It waits for that with no row locked: the app next starts a run under the
// parent's key, and would wait for the write, which waits for the pause, which waits for
// the app.
func TestAParentThatGoesOnWaitsForNoPause(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	for what, write := range map[string]func(r *deadRig, kid workflow.RunID) error{
		"Resume": func(r *deadRig, kid workflow.RunID) error {
			_, err := r.be.Resume(r.ctx, kid)
			return err
		},
		"Reset": func(r *deadRig, kid workflow.RunID) error {
			lease, err := r.be.AcquireForOperator(r.ctx, kid)
			if err == nil {
				_, err = r.be.Reset(r.ctx, kid, lease, journal.ResetRequest{From: journal.FromBody})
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
			app.waiter("the write to wait for the pause", pause)

			app.free("the parent's row, while the write waits for the pause", parent.ID)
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
