package enginetest_test

import (
	"context"
	"database/sql/driver"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// CancelMatching finds the runs in one read and cancels them in a transaction of its
// own. Between the two somebody repairs a failed run: it matches a cancel of the failed
// runs no more, so it goes on, and the other failed run is cancelled.
func TestCancelMatchingLeavesARunRepairedSinceItWasFound(t *testing.T) {
	repairs := map[string]func(r *rig, id workflow.RunID) error{
		"resume": func(r *rig, id workflow.RunID) error { _, err := r.be.Resume(r.ctx, id); return err },
		"reset": func(r *rig, id workflow.RunID) error {
			l, err := r.be.AcquireForOperator(r.ctx, id)
			if err == nil {
				_, err = r.be.Reset(r.ctx, id, l, journal.ResetRequest{From: journal.FromStart})
			}
			return err
		},
	}
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		for name, repair := range repairs {
			t.Run(name, func(t *testing.T) {
				r := newRig(t, context.Background(), e, nil)
				var ids []workflow.RunID
				for range 2 {
					ids = append(ids, r.create("bulk"))
					c := r.claim(1, "bulk")[0]
					saved := journal.Record{Key: "step#0", ID: "step", Kind: journal.KindDo, Action: "x", Status: journal.StatusDone, Attempt: 1}
					if err := r.be.Put(r.ctx, c.Row.ID, c.Lease, saved); err != nil { // a plain job is not resumed
						t.Fatal(err)
					}
					r.settle(c, journal.Settlement{Status: journal.RunFailed})
				}
				found, repaired := false, false
				be := watchedStore(t, e, r.s, r.loc, &faults{
					seen: func(q string, _ []driver.NamedValue) {
						found = found || strings.Contains(q, "cancel_asked = 1 AND (lease_until")
					},
					every: func(what string) {
						if found && !repaired && what == "BEGIN" { // it holds nothing yet
							repaired = true
							if err := repair(&r, ids[0]); err != nil {
								t.Errorf("%s: %v", name, err)
							}
						}
					},
				})
				n, _, err := be.CancelMatching(r.ctx, backend.RunQuery{Flow: "bulk", Statuses: []workflow.RunStatus{journal.RunFailed}})
				if err != nil || n != 1 || !repaired {
					t.Errorf("it cancelled %d runs, %v (repaired meanwhile: %v), want 1", n, err, repaired)
				}
				if a, b := r.status(ids[0]), r.status(ids[1]); a != journal.RunQueued || b != journal.RunCancelled {
					t.Errorf("the repaired run is %s and the other %s, want queued and cancelled", a, b)
				}
			})
		}
	})
}
