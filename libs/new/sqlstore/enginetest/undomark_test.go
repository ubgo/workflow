package enginetest_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestAResetOfAChildClearsTheMarksAboveIt: two children were given back by an undo of each,
// which marked every run above them too. An engine's reset of the one leaves the marks of
// the other, and its reset of the other takes out both that are left: the parent's and the
// one above that, which such a write first reads without a lock on Postgres.
func TestAResetOfAChildClearsTheMarksAboveIt(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newDeadRig(t, e)
		failed := journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "down"}}
		top := r.running(nil)
		r.called(top, "mid#0", "mid")
		nr := childRun(top, "mid#0", "mid", 0, 0)
		r.add(nr)
		mid := r.take(nr.ID)[0]

		// pays makes a child of mid that charged and failed.
		pays := func(key string) workflow.RunID {
			r.called(mid, key+"#0", key)
			nr := childRun(mid, key+"#0", key, 0, 0)
			r.add(nr)
			c := r.take(nr.ID)[0]
			if err := r.be.Put(r.ctx, nr.ID, c.Lease, journal.Record{Key: "charge#0", ID: "charge", Kind: journal.KindDo, Action: "charge",
				Status: journal.StatusDone, Attempt: 1, Request: key + "/charge#0", Input: []byte(`1`), Output: []byte(`1`)}); err != nil {
				t.Fatal(err)
			}
			r.settle(c, failed)
			return nr.ID
		}
		a, b := pays("a"), pays("b")
		r.settle(mid, failed)
		r.settle(top, failed)

		mark := func(run workflow.RunID, m journal.UndoMark) {
			t.Helper()
			if _, err := r.s.Begin(r.ctx, journal.BeginRequest{Run: run, Operator: true, Undone: &m, Now: r.clk.Now()}); err != nil {
				t.Fatal(err)
			}
		}
		for key, id := range map[string]workflow.RunID{"a": a, "b": b} {
			mark(id, journal.UndoMark{Whole: true, Calls: []journal.UndoneCall{{Identity: key + "/charge#0"}}})
			mark(mid.Row.ID, journal.UndoMark{Calls: []journal.UndoneCall{{Identity: key}}})
			mark(top.Row.ID, journal.UndoMark{Calls: []journal.UndoneCall{{Identity: "mid"}}})
		}
		marks := func() string {
			t.Helper()
			var out []string
			for _, id := range []workflow.RunID{a, b, mid.Row.ID, top.Row.ID} {
				v, err := r.be.View(r.ctx, id)
				if err != nil {
					t.Fatal(err)
				}
				said := "-"
				if v.Undone != nil {
					said = fmt.Sprint(len(v.Undone.Calls), " ", v.Undone.Calls[0].Identity)
				}
				out = append(out, said)
			}
			return strings.Join(out, ", ")
		}
		reset := func(id workflow.RunID) {
			t.Helper()
			l, err := r.be.AcquireForOperator(r.ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := r.be.Reset(r.ctx, id, l, journal.ResetRequest{From: "charge#0", NextKey: []string{"charge#0"}}); err != nil {
				t.Fatal(err)
			}
		}
		reset(a)
		if got, want := marks(), "-, 1 b/charge#0, 1 b, 1 mid"; got != want {
			t.Errorf("after the reset of a the marks of a, b, their parent and the run above are %s; want %s", got, want)
		}
		reset(b)
		if got, want := marks(), "-, -, -, -"; got != want {
			t.Errorf("after the reset of b the marks of a, b, their parent and the run above are %s; want %s", got, want)
		}
	})
}
