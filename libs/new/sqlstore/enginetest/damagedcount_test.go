package enginetest_test

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// A count that the store adds to or takes from, and that holds a text. SQLite takes the
// text for 0 in a sum, so the sum is a good number again and wrong, and nothing says so.

// damaged is a rig on SQLite, its log, and a statement on one of its tables.
func damaged(t *testing.T) (r *deadRig, log *bytes.Buffer, exec func(table, q string)) {
	log = &bytes.Buffer{}
	e := enginetest.SQLite()
	clk := clock.NewFake(time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC))
	r = &deadRig{newRig(t, limited(t, time.Minute), e, clk, logged(log))}
	return r, log, func(table, q string) {
		t.Helper()
		res, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+e.Table(r.loc, table)+" SET "+q)
		if err != nil {
			t.Fatal(err)
		}
		if n, err := res.RowsAffected(); err != nil || n == 0 {
			t.Fatalf("setting: %q changed %d rows, %v", q, n, err)
		}
	}
}

// TestADamagedCountOfSlotsGivesNoneTooMany: two runs wait for the one slot of a key, and
// the run that has it ends, or asks for another key in its place.
func TestADamagedCountOfSlotsGivesNoneTooMany(t *testing.T) {
	for _, c := range []struct {
		name, table string
		renames     bool // the run does not end
		want        int  // how many of the waiters may run then
	}{
		{"setting", "", false, 1},
		{"setting, another key", "", true, 1},
		{"the count of the key", "limits", false, 0},
		{"the count of the key, another key", "limits", true, 0},
		{"the slot of the run", "run_limits", false, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			r, log, exec := damaged(t)
			run := func(id string) backend.Claimed {
				nr := planRun()
				nr.ID = workflow.RunID(id)
				r.add(nr)
				return r.take(nr.ID)[0]
			}
			holder := run("holder")
			if !r.admit(holder, "k") || r.admit(run("first"), "k") || r.admit(run("second"), "k") {
				t.Fatal("setting: the slot went to the wrong run")
			}
			if c.table != "" {
				exec(c.table, "held = 'high' WHERE held = 1")
			}
			if !c.renames {
				r.finish(holder)
			} else if !r.admit(holder, "other") {
				t.Fatal("setting: the run did not get a slot of the other key")
			}
			admitted := func() (n int) {
				for _, w := range r.claim(10, "plan") {
					if r.admit(w, "k") {
						n++
					}
				}
				return n
			}
			if got := admitted(); got != c.want {
				t.Errorf("%d waiters run, want %d", got, c.want)
			}
			if c.table != "limits" {
				return
			}
			if !strings.Contains(log.String(), "limit=k") {
				t.Errorf("the log does not name the key:\n%s", log)
			}
			exec(c.table, "held = 0 WHERE held = 'high'") // as somebody mends it
			if err := r.be.SetLimit(r.ctx, "k", backend.MaxRuns(1)); err != nil {
				t.Fatal(err)
			}
			if got := admitted(); got != 1 {
				t.Errorf("after the row was mended %d waiters run, want 1", got)
			}
		})
	}
}

// TestADamagedCountOfEndsLosesNone: one of two children has ended when the count of the
// group is damaged. The end of the other is refused and names the parent, and once the
// count is mended it tells the parent.
func TestADamagedCountOfEndsLosesNone(t *testing.T) {
	r, _, exec := damaged(t)
	parent := r.running(nil)
	kids := r.take(r.spawn(parent, "kids#0", 2, nil)...)
	r.settle(parent, journal.Settlement{Status: journal.RunWaiting})
	r.finish(kids[0])
	exec("group_parts", "ended = 'high'")
	done := doneSettle
	done.Run = kids[1].Row.ID
	_, err := r.be.Settle(r.ctx, kids[1].Lease, done)
	if d := (*backend.DamagedError)(nil); !errors.As(err, &d) || !strings.Contains(err.Error(), string(parent.Row.ID)) {
		t.Errorf("the end of the second child: %v; want a DamagedError that names the parent", err)
	}
	if n := r.count("SELECT COUNT(*) FROM " + r.e.Table(r.loc, "group_parts") + " WHERE ended = 'high'"); n != 1 {
		t.Error("the count was written over, and the first end is lost")
	}
	exec("group_parts", "ended = 1")
	r.finish(kids[1])
	if got := r.status(parent.Row.ID); got != workflow.StatusQueued {
		t.Errorf("both children have ended and the parent is %s", got)
	}
}
