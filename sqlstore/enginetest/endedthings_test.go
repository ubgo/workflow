package enginetest_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// endedThings are the things a store has many of once an app is a year old, each made
// here and over at once. i is another number each time.
var endedThings = map[string]func(ctx context.Context, be *sqlstore.Backend, i int) error{
	"runs":       endedRun(func(*backend.NewRun, int) {}),
	"priorities": endedRun(func(nr *backend.NewRun, i int) { nr.Priority = i }),
	"queues":     endedRun(func(nr *backend.NewRun, i int) { nr.Queue = "q" + strconv.Itoa(i) }),
	"needs":      endedRun(func(nr *backend.NewRun, i int) { nr.KeyHash = "hmac-sha256:k" + strconv.Itoa(i) }),
	"versions":   endedRun(func(nr *backend.NewRun, i int) { nr.Version = i }),
	"flows":      endedRun(func(nr *backend.NewRun, i int) { nr.Flow = "old-" + strconv.Itoa(i) }),
	"kept keys": endedRun(func(nr *backend.NewRun, i int) {
		nr.Key, nr.KeepKey = "order-"+strconv.Itoa(i), true
	}),
	"labels": endedRun(func(nr *backend.NewRun, i int) { nr.Labels = map[string]string{"order": strconv.Itoa(i)} }),
	"limit keys": endedRun(func(nr *backend.NewRun, i int) {
		nr.Limits = []journal.LimitKey{{Key: "customer-" + strconv.Itoa(i), Max: 1}}
	}),
	"changed limits": func(ctx context.Context, be *sqlstore.Backend, i int) error {
		return be.SetLimit(ctx, "tenant-"+strconv.Itoa(i), backend.MaxRuns(1))
	},
	"workers": func(ctx context.Context, be *sqlstore.Backend, i int) error {
		n := "gone-" + strconv.Itoa(i)
		if _, _, err := be.Claim(ctx, claimBy(n, time.Minute, 0, "plan")); err != nil {
			return err
		}
		return be.Leave(ctx, n)
	},
	"schedules": func(ctx context.Context, be *sqlstore.Backend, i int) error {
		row := endedSchedule("gone-" + strconv.Itoa(i))
		if err := be.PutSchedule(ctx, row, true); err != nil {
			return err
		}
		return be.DeleteSchedule(ctx, row.Def.Flow, row.Def.Name)
	},
	"pauses": func(ctx context.Context, be *sqlstore.Backend, i int) error {
		t := backend.PauseTarget{Flow: "paused-" + strconv.Itoa(i)}
		if err := be.SetPaused(ctx, t, true); err != nil {
			return err
		}
		return be.SetPaused(ctx, t, false)
	},
}

// endedRun makes a run of flow "plan", changed by set, and cancels it.
func endedRun(set func(nr *backend.NewRun, i int)) func(context.Context, *sqlstore.Backend, int) error {
	return func(ctx context.Context, be *sqlstore.Backend, i int) error {
		nr := planRun()
		set(&nr, i)
		if _, err := be.Create(ctx, nr); err != nil {
			return err
		}
		_, err := be.Cancel(ctx, nr.ID)
		return err
	}
}

func endedSchedule(name string) backend.ScheduleRow {
	return backend.ScheduleRow{Hash: "h", Next: time.Now().Add(-time.Hour),
		Def: workflow.ScheduleDef{Flow: "plan", Name: name, Spec: cron.Spec{Expr: "0 * * * *"}, Input: []byte(`{}`), Revision: 1}}
}

// day is what workers and operators ask of a store in a day: every method of the
// backend, on runs of its own that are over at the end. It answers how many statements
// each took.
type day struct {
	t    *testing.T
	ctx  context.Context
	be   *sqlstore.Backend
	n    *atomic.Int64
	took map[string]int64
}

func (d *day) ask(what string, err func() error) {
	d.t.Helper()
	from := d.n.Load()
	if err := err(); err != nil {
		d.t.Fatalf("%s: %v", what, err)
	}
	d.took[what] += d.n.Load() - from
}

// settle ends the pass of c.
func (d *day) settle(what string, c backend.Claimed, s journal.Settlement) {
	d.t.Helper()
	d.ask(what, func() error {
		s.Run = c.Row.ID
		_, err := d.be.Settle(d.ctx, c.Lease, s)
		return err
	})
}

// claim takes the one run that is due.
func (d *day) claim(what string) (c backend.Claimed) {
	d.t.Helper()
	d.ask(what, func() error {
		cs, _, err := d.be.Claim(d.ctx, planClaim(10))
		if err == nil && len(cs) != 1 {
			err = errors.New("claimed " + strconv.Itoa(len(cs)) + " runs, want 1")
		}
		if err == nil {
			c = cs[0]
		}
		return err
	})
	return c
}

func (d *day) create(what string, nr backend.NewRun) {
	d.t.Helper()
	d.ask(what, func() error { _, err := d.be.Create(d.ctx, nr); return err })
}

func (d *day) runs() {
	ctx, be := d.ctx, d.be
	d.ask("Claim of nothing", func() error {
		cs, _, err := be.Claim(ctx, planClaim(10))
		if len(cs) != 0 {
			return errors.New("a run is due before the day began")
		}
		return err
	})
	limited := planRun()
	limited.Key = "limited-" + string(limited.ID)
	limited.Limits = []journal.LimitKey{{Key: "live", Max: 1}}
	d.create("Create with a limit", limited)
	c := d.claim("Claim")
	d.ask("Admit", func() error {
		ok, _, err := be.Admit(ctx, backend.Admission{Run: c.Row.ID, Lease: c.Lease, Keys: limited.Limits})
		if err == nil && !ok {
			err = errors.New("the only run of its key was not let in")
		}
		return err
	})
	d.ask("Holding", func() error { _, _, err := be.Holding(ctx, "live"); return err })
	d.ask("Holders", func() error { _, _, err := be.Holders(ctx, "live", 10); return err })
	d.ask("Waiters", func() error { _, err := be.Waiters(ctx, "", 10); return err })
	d.ask("Put", func() error {
		return be.Put(ctx, c.Row.ID, c.Lease, journal.Record{Key: "a#0", ID: "a", Kind: journal.KindRun, Status: journal.StatusDone, Attempt: c.Begun.Attempt, Output: []byte(`1`)})
	})
	d.ask("Renew", func() error { _, err := be.Renew(ctx, c.Row.ID, c.Lease, time.Minute); return err })
	d.settle("Settle: fails", c, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}})
	d.ask("Resume", func() error { _, err := be.Resume(ctx, c.Row.ID); return err })
	d.settle("Settle: gives back", d.claim("Claim"), journal.Settlement{Abandon: true})
	d.settle("Settle: goes on as new", d.claim("Claim"), journal.Settlement{Status: journal.RunQueued,
		Continue: &journal.Continue{Input: []byte(`{}`), Codec: "json", Instance: journal.NewInstanceID()}})
	d.settle("Settle: done", d.claim("Claim"), doneSettle)
	var l journal.Lease
	d.ask("AcquireForOperator", func() (err error) { l, err = be.AcquireForOperator(ctx, c.Row.ID); return err })
	d.ask("Reset", func() error {
		_, err := be.Reset(ctx, c.Row.ID, l, journal.ResetRequest{From: journal.FromStart})
		return err
	})
	d.ask("Cancel", func() error { _, err := be.Cancel(ctx, c.Row.ID); return err })
	d.ask("Get", func() error { _, err := be.Get(ctx, workflow.RunRef{ID: c.Row.ID}); return err })
	d.ask("View", func() error { _, err := be.View(ctx, c.Row.ID); return err })
}

func (d *day) operators() {
	ctx, be := d.ctx, d.be
	live := planRun()
	live.DueAt = time.Now().Add(time.Hour)
	d.create("Create", live)
	d.ask("Versions", func() error { _, err := be.Versions(ctx); return err })
	d.ask("Lacked", func() error {
		_, err := be.Lacked(ctx, backend.LackedQuery{Flows: []string{"plan"}, Before: time.Now().Add(-time.Second)})
		return err
	})
	d.ask("Query", func() error { _, err := be.Query(ctx, backend.RunQuery{Flow: "plan", Limit: 5}); return err })
	d.ask("Live", func() error { _, err := be.Live(ctx, "plan", 1, 10); return err })
	d.ask("Done", func() error { _, err := be.Done(ctx, "plan", 1, 10); return err })
	d.ask("FlowVersion", func() error { _, err := be.FlowVersion(ctx, backend.FlowVersionOp{Flow: "plan"}); return err })
	d.ask("SetLimit", func() error { return be.SetLimit(ctx, "live", backend.MaxRuns(1)) })
	for _, t := range []backend.PauseTarget{{Flow: "plan"}, {}} {
		d.ask("SetPaused", func() error { return be.SetPaused(ctx, t, true) })
		d.ask("Paused", func() error { _, err := be.Paused(ctx); return err })
		d.ask("SetPaused, off", func() error { return be.SetPaused(ctx, t, false) })
	}
	row := endedSchedule("live")
	d.ask("PutSchedule", func() error { return be.PutSchedule(ctx, row, true) })
	d.ask("ListSchedules", func() error { _, err := be.ListSchedules(ctx); return err })
	d.ask("FireDue", func() error { _, err := be.FireDue(ctx, 10); return err })
	d.ask("DeleteSchedule", func() error { return be.DeleteSchedule(ctx, "plan", "live") })
	d.ask("Heartbeat", func() error { return be.Heartbeat(ctx, backend.NodeInfo{Node: "n2"}) })
	d.ask("Nodes", func() error { _, err := be.Nodes(ctx, time.Minute); return err })
	d.ask("Leave", func() error { return be.Leave(ctx, "n2") })
	d.ask("Prune of nothing", func() error {
		n, err := be.Prune(ctx, backend.PruneRequest{Before: time.Now().Add(-time.Hour), KeysBefore: time.Now().Add(-time.Hour), N: 100})
		if err == nil && n != 0 {
			err = errors.New("something was pruned")
		}
		return err
	})
	d.ask("CancelMatching", func() error {
		_, _, err := be.CancelMatching(ctx, backend.RunQuery{Flow: "plan", Limit: 10})
		return err
	})
}

// No method of the backend sends more statements beside 100 things that are over than
// beside 10: runs that ended under priorities, queues, keys and versions of their own,
// and workers, schedules and pauses that are gone. What grew by one for each made a
// store slower with every month of its life.
func TestNoMethodPaysForWhatIsOver(t *testing.T) {
	const few, many, slack = 10, 100, 2
	for kind, add := range endedThings {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
				ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
				defer cancel()
				loc := e.Loc(t)
				healthy := e.Open(t, loc)
				counted, n := countedStore(t, e, healthy, loc)
				made := 0
				beside := func(things int) map[string]int64 {
					for ; made < things; made++ {
						if err := add(ctx, healthy.Backend(), made+1); err != nil {
							t.Fatal(err)
						}
					}
					d := &day{t: t, ctx: ctx, be: counted, n: n, took: map[string]int64{}}
					d.runs()
					d.operators()
					return d.took
				}
				beside(1) // the first day writes the flow and the worker
				a, b := beside(few), beside(many)
				var whats []string
				for what := range b {
					whats = append(whats, what)
				}
				slices.Sort(whats)
				for _, what := range whats {
					if b[what] > a[what]+slack {
						t.Errorf("%s took %d statements beside %d %s that are over, and %d beside %d", what, a[what], few, kind, b[what], many)
					}
				}
			})
		})
	}
}
