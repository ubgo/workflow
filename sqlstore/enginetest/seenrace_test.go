package enginetest_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestAChargeBesideAResetThatWasPlanned (Postgres): an operator resets a parent with the
// mark of a plan, and at the same moment its child saves a charge. Both wait for the
// child's row, which somebody else holds, and the one that asked first gets it first. When
// that is the charge, the reset sees it and is refused. When it is the reset, the charge
// comes after it, and no yes was saved for a child that still runs. So the parent's call
// waits until that child has ended, and then asks about the charge.
func TestAChargeBesideAResetThatWasPlanned(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	for name, chargeFirst := range map[string]bool{"the charge first": true, "the reset first": false} {
		t.Run(name, func(t *testing.T) {
			r, failed := newDeadRig(t, e), &journal.SavedError{Msg: "no"}
			p := r.running(nil)
			r.called(p, "c#0", "kid")
			nr := childRun(p, "c#0", "kid", 0, 0)
			if _, err := r.be.Create(r.ctx, nr); err != nil {
				t.Fatal(err)
			}
			kid := claimID(t, r.ctx, r.be, nr.ID)[nr.ID]
			r.settle(p, journal.Settlement{Status: journal.RunFailed, Err: failed})

			read := func(id workflow.RunID) (journal.View, error) { return r.be.View(r.ctx, id) }
			v, err := read(p.Row.ID)
			if err != nil {
				t.Fatal(err)
			}
			req := journal.ResetRequest{From: "c#0", NextKey: []string{"c#0"}}
			plan, err := journal.PlanReset(v, req, read)
			if err != nil {
				t.Fatal(err)
			}
			req.Seen = plan.Mark
			lease, err := r.be.AcquireForOperator(r.ctx, p.Row.ID)
			if err != nil {
				t.Fatal(err)
			}

			release := holdRow(t, r.s.DB(), r.loc+"runs", nr.ID)
			defer release()
			charged, reset := make(chan error, 1), make(chan error, 1)
			acts := []func(){
				func() {
					charged <- r.be.Put(r.ctx, nr.ID, kid.Lease, journal.Record{Key: "charge#0", ID: "charge", Kind: journal.KindDo, Action: "bank",
						Request: "charge", Status: journal.StatusDone, Attempt: 1})
				},
				func() {
					_, err := r.be.Reset(r.ctx, p.Row.ID, lease, req)
					reset <- err
				},
			}
			if !chargeFirst {
				acts[0], acts[1] = acts[1], acts[0]
			}
			go acts[0]()
			r.blocked(1)
			go acts[1]()
			r.blocked(2)
			release()
			if err := <-charged; err != nil {
				t.Errorf("the charge: %v", err)
			}
			if err := <-reset; chargeFirst != errors.Is(err, journal.ErrPlanChanged) || !chargeFirst && err != nil {
				t.Errorf("the reset: %v", err)
			}
			if v, err = read(p.Row.ID); err != nil || len(v.Accepted) > 0 || (v.Attempt == 1) != chargeFirst {
				t.Errorf("the parent is at attempt %d and says yes to %v (%v)", v.Attempt, v.Accepted, err)
			}
			if chargeFirst {
				return
			}

			again := func() (backend.Claimed, []backend.Created, error) {
				c := claimID(t, r.ctx, r.be, p.Row.ID)[p.Row.ID]
				r.called(c, "c#0", "kid")
				next := childRun(c, "c#0", journal.WithDecline("kid", 1), 0, 0)
				next.Parent.Identity = "kid"
				made, err := r.be.Create(r.ctx, next)
				return c, made, err
			}
			c, made, err := again()
			if err != nil || !made[0].Stopping || made[0].ID != "" {
				t.Fatalf("a new child while the old one still runs: %+v, %v", made, err)
			}
			r.settle(c, journal.Settlement{Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindCall, Key: "c#0", Child: "kid"}}})
			r.settle(kid, journal.Settlement{Status: journal.RunFailed, Anchor: "charge#0", Err: failed})
			if _, made, err = again(); !errors.Is(err, journal.ErrUnsettled) || !strings.Contains(err.Error(), "charge#0") {
				t.Errorf("a new child over a charge that nobody saw: %+v, %v", made, err)
			}
		})
	}
}
