package enginetest_test

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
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

// thing is a kind of thing a store has many of once an app is a year old: over, or idle.
type thing struct {
	add func(ctx context.Context, be *sqlstore.Backend, i int) error // makes one; i is another number each time
	// perClaim is how many statements a claim, and a look for lacked keys, may send for
	// each. why says why it is not 0.
	perClaim int64
	// perUnpause is how many the end of a pause may send for each.
	perUnpause int64
	why        string
}

var overThings = map[string]thing{
	"cancelled runs":  {add: endedRun(func(*backend.NewRun, int) {})},
	"done runs":       {add: workedRun(doneSettle, func(*backend.NewRun, int) {})},
	"failed runs":     {add: workedRun(failedSettle, func(nr *backend.NewRun, i int) { nr.Priority = i })},
	"priorities":      {add: endedRun(withPriority)},
	"priorities done": {add: workedRun(doneSettle, withPriority)},
	"queues":          {add: endedRun(withQueue)},
	"queues done":     {add: workedRun(doneSettle, withQueue)},
	"needs":           {add: endedRun(withNeed)},
	"versions":        {add: endedRun(func(nr *backend.NewRun, i int) { nr.Version = 100 + i })},
	"flows":           {add: endedRun(func(nr *backend.NewRun, i int) { nr.Flow = "old-" + strconv.Itoa(i) })},
	"kept keys":       {add: endedRun(func(nr *backend.NewRun, i int) { nr.Key, nr.KeepKey = "order-"+strconv.Itoa(i), true })},
	"labels":          {add: endedRun(func(nr *backend.NewRun, i int) { nr.Labels = map[string]string{"order": strconv.Itoa(i)} })},
	"limit keys":      {add: endedRun(withLimit)},
	"limit keys done": {add: workedRun(doneSettle, withLimit)},
	"changed limits": {add: func(ctx context.Context, be *sqlstore.Backend, i int) error {
		return be.SetLimit(ctx, "tenant-"+strconv.Itoa(i), backend.MaxRuns(1))
	}},
	"workers": {add: func(ctx context.Context, be *sqlstore.Backend, i int) error {
		if err := idleWorker(ctx, be, i); err != nil {
			return err
		}
		return be.Leave(ctx, "idle-"+strconv.Itoa(i))
	}},
	"schedules": {add: func(ctx context.Context, be *sqlstore.Backend, i int) error {
		if err := idleSchedule(ctx, be, i); err != nil {
			return err
		}
		return be.DeleteSchedule(ctx, "plan", "idle-"+strconv.Itoa(i))
	}},
	"pauses": {add: func(ctx context.Context, be *sqlstore.Backend, i int) error {
		if err := idlePause(ctx, be, i); err != nil {
			return err
		}
		return be.SetPaused(ctx, backend.PauseTarget{Flow: "paused-" + strconv.Itoa(i)}, false)
	}},
}

const walks = "a claim walks the live queues, needs and priorities one by one, to take the first run of each"

var idleThings = map[string]thing{
	"runs not due":       {add: idleRun(func(*backend.NewRun, int) {})},
	"priorities not due": {add: idleRun(withPriority), perClaim: 4, why: walks},
	"queues not due":     {add: idleRun(withQueue), perClaim: 4, why: walks},
	"needs nobody has":   {add: idleRun(withNeed), perClaim: 4, why: walks},
	"versions not due":   {add: idleRun(func(nr *backend.NewRun, i int) { nr.Version = 100 + i })},
	"flows not due":      {add: idleRun(func(nr *backend.NewRun, i int) { nr.Flow = "other-" + strconv.Itoa(i) })},
	"runs that wait for room": {add: waitingForRoom, perUnpause: 3,
		why: "the end of a pause offers the free slots of each key its runs wait for, under the lock of that key"},
	"workers without work": {add: idleWorker},
	"schedules not due":    {add: idleSchedule},
	"paused schedules": {add: func(ctx context.Context, be *sqlstore.Backend, i int) error {
		row := planSchedule("idle-"+strconv.Itoa(i), -time.Hour)
		row.Paused = true
		if err := be.PutSchedule(ctx, row, true); err != nil {
			return err
		}
		return be.SetSchedulePaused(ctx, "plan", row.Def.Name, true)
	}},
	"pauses of other flows": {add: idlePause},
}

func withPriority(nr *backend.NewRun, i int) { nr.Priority = i }
func withQueue(nr *backend.NewRun, i int)    { nr.Queue = "q" + strconv.Itoa(i) }
func withNeed(nr *backend.NewRun, i int)     { nr.KeyHash = "hmac-sha256:k" + strconv.Itoa(i) }
func withLimit(nr *backend.NewRun, i int) {
	nr.Limits = []journal.LimitKey{{Key: "customer-" + strconv.Itoa(i), Max: 1}}
}

var failedSettle = journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}}

func savedCall(attempt int) journal.Record {
	return journal.Record{Key: "a#0", ID: "a", Kind: journal.KindRun, Status: journal.StatusDone, Attempt: attempt, Output: []byte(`1`)}
}

// workedRun makes a run of flow "plan", changed by set, that goes the whole way: it is
// claimed, let in, saves a call and settles as end.
func workedRun(end journal.Settlement, set func(nr *backend.NewRun, i int)) func(context.Context, *sqlstore.Backend, int) error {
	return func(ctx context.Context, be *sqlstore.Backend, i int) error {
		nr := planRun()
		set(&nr, i)
		c, err := claimedNew(ctx, be, nr)
		if err != nil {
			return err
		}
		if ok, _, err := be.Admit(ctx, backend.Admission{Run: nr.ID, Lease: c.Lease, Keys: nr.Limits}); err != nil || !ok {
			return errors.Join(err, errors.New("not let in"))
		}
		if err := be.Put(ctx, nr.ID, c.Lease, savedCall(c.Begun.Attempt)); err != nil {
			return err
		}
		s := end
		s.Run = nr.ID
		_, err = be.Settle(ctx, c.Lease, s)
		return err
	}
}

// claimedNew starts nr and claims it, the only run that is due.
func claimedNew(ctx context.Context, be *sqlstore.Backend, nr backend.NewRun) (backend.Claimed, error) {
	if _, err := be.Create(ctx, nr); err != nil {
		return backend.Claimed{}, err
	}
	cs, _, err := be.Claim(ctx, planClaim(10))
	if err == nil && (len(cs) != 1 || cs[0].Row.ID != nr.ID) {
		err = errors.New("claimed " + strconv.Itoa(len(cs)) + " runs, want the new one")
	}
	if err != nil {
		return backend.Claimed{}, err
	}
	return cs[0], nil
}

// idleRun makes a run that is due in an hour.
func idleRun(set func(nr *backend.NewRun, i int)) func(context.Context, *sqlstore.Backend, int) error {
	return func(ctx context.Context, be *sqlstore.Backend, i int) error {
		nr := planRun()
		nr.DueAt = time.Now().Add(time.Hour)
		set(&nr, i)
		_, err := be.Create(ctx, nr)
		return err
	}
}

// waitingForRoom makes a run that waits for a limit key of its own, which is full.
func waitingForRoom(ctx context.Context, be *sqlstore.Backend, i int) error {
	key := "full-" + strconv.Itoa(i)
	if err := be.SetLimit(ctx, key, backend.MaxRuns(0)); err != nil {
		return err
	}
	nr := planRun()
	nr.Limits = []journal.LimitKey{{Key: key, Max: 1}}
	c, err := claimedNew(ctx, be, nr)
	if err != nil {
		return err
	}
	ok, _, err := be.Admit(ctx, backend.Admission{Run: nr.ID, Lease: c.Lease, Keys: nr.Limits})
	if err == nil && ok {
		err = errors.New("a run was let in where there is no room")
	}
	return err
}

func idleWorker(ctx context.Context, be *sqlstore.Backend, i int) error {
	_, _, err := be.Claim(ctx, claimBy("idle-"+strconv.Itoa(i), time.Minute, 0, "plan"))
	return err
}

func idleSchedule(ctx context.Context, be *sqlstore.Backend, i int) error {
	return be.PutSchedule(ctx, planSchedule("idle-"+strconv.Itoa(i), time.Hour), true)
}

func idlePause(ctx context.Context, be *sqlstore.Backend, i int) error {
	return be.SetPaused(ctx, backend.PauseTarget{Flow: "paused-" + strconv.Itoa(i)}, true)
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

// planSchedule is a schedule of flow "plan", due in so long.
func planSchedule(name string, in time.Duration) backend.ScheduleRow {
	return backend.ScheduleRow{Hash: "h", Next: time.Now().Add(in).Truncate(time.Microsecond),
		Def: workflow.ScheduleDef{Flow: "plan", Name: name, Spec: cron.Spec{Expr: "0 * * * *"}, Input: []byte(`{}`), Revision: 1}}
}

// day is what workers and operators ask of a store in a day: every method of the
// backend, on runs of its own that are over at the end. It answers how many statements
// each took at most, by the method's name and, after a colon, how it was called.
type day struct {
	t    *testing.T
	ctx  context.Context
	be   *sqlstore.Backend
	n    *atomic.Int64
	took map[string]int64
}

// notInADay are the methods a day does not ask, and why.
var notInADay = map[string]string{
	"Has":      "asks no database",
	"Features": "asks no database",
	"Store":    "asks no database",
	"Now":      "reads the clock alone",
	"Listen":   "holds a connection, and reads no table",
}

func (d *day) ask(what string, do func() error) {
	d.t.Helper()
	from := d.n.Load()
	if err := do(); err != nil {
		d.t.Fatalf("%s: %v", what, err)
	}
	d.took[what] = max(d.took[what], d.n.Load()-from)
}

// inTx asks in a transaction of the app.
func (d *day) inTx(what string, do func(tx *sql.Tx) error) {
	d.t.Helper()
	d.ask(what, func() error {
		tx, err := d.be.Store().DB().BeginTx(d.ctx, nil)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		if err := do(tx); err != nil {
			return err
		}
		return tx.Commit()
	})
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
func (d *day) claim() (c backend.Claimed) {
	d.t.Helper()
	d.ask("Claim", func() error {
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

// claimNothing is a claim that finds no run.
func (d *day) claimNothing(what string, req backend.ClaimRequest) {
	d.t.Helper()
	d.ask(what, func() error {
		cs, _, err := d.be.Claim(d.ctx, req)
		if err == nil && len(cs) != 0 {
			err = errors.New("a run is due before the day began")
		}
		return err
	})
}

func (d *day) create(what string, nr backend.NewRun) {
	d.t.Helper()
	d.ask(what, func() error { _, err := d.be.Create(d.ctx, nr); return err })
}

// run is the life of a run under a limit.
func (d *day) run() {
	ctx, be := d.ctx, d.be
	req := planClaim(10)
	d.claimNothing("Claim: nothing due", req)
	req.Holds = func(string) bool { return true }
	d.claimNothing("Claim: nothing due, has every key", req)
	req.Queues = []string{"mine"}
	d.claimNothing("Claim: nothing due in its queue", req)
	nr := planRun()
	nr.Key, nr.KeepKey = "day-"+string(nr.ID), true
	nr.Limits = []journal.LimitKey{{Key: "live", Max: 1}}
	d.create("Create: with a limit", nr)
	d.create("Create: again", nr)
	c := d.claim()
	d.ask("Admit", func() error {
		ok, _, err := be.Admit(ctx, backend.Admission{Run: nr.ID, Lease: c.Lease, Keys: nr.Limits})
		if err == nil && !ok {
			err = errors.New("the only run of its key was not let in")
		}
		return err
	})
	d.ask("Holding", func() error { _, _, err := be.Holding(ctx, "live"); return err })
	d.ask("Holders", func() error { _, _, err := be.Holders(ctx, "live", 10); return err })
	d.ask("Waiters", func() error { _, err := be.Waiters(ctx, "", 10); return err })
	d.ask("Put", func() error { return be.Put(ctx, nr.ID, c.Lease, savedCall(c.Begun.Attempt)) })
	d.ask("Snapshot", func() error { _, err := be.Snapshot(ctx, nr.ID); return err })
	d.ask("Input", func() error { _, err := be.Input(ctx, nr.ID, "a#0"); return err })
	d.ask("Renew", func() error { _, err := be.Renew(ctx, nr.ID, c.Lease, time.Minute); return err })
	d.settle("Settle: fails", c, failedSettle)
	d.ask("Resume", func() error { _, err := be.Resume(ctx, nr.ID); return err })
	d.settle("Settle: gives back", d.claim(), journal.Settlement{Abandon: true})
	d.settle("Settle: goes on as new", d.claim(), journal.Settlement{Status: journal.RunQueued,
		Continue: &journal.Continue{Input: []byte(`{}`), Codec: "json", Instance: journal.NewInstanceID()}})
	d.settle("Settle: waits", d.claim(), journal.Settlement{Status: journal.RunWaiting,
		Waits: []journal.Waiting{{Kind: journal.KindWait, Key: "w#0", Signal: "go"}}})
	d.ask("Deliver", func() error {
		_, err := be.Deliver(ctx, nr.ID, journal.Record{ID: "go", DeliveryID: "1", Output: []byte(`1`), Codec: "json"})
		return err
	})
	d.settle("Settle: done", d.claim(), doneSettle)
	var l journal.Lease
	d.ask("AcquireForOperator", func() (err error) { l, err = be.AcquireForOperator(ctx, nr.ID); return err })
	d.ask("Reset", func() error {
		_, err := be.Reset(ctx, nr.ID, l, journal.ResetRequest{From: journal.FromStart})
		return err
	})
	d.ask("Cancel", func() error { _, err := be.Cancel(ctx, nr.ID); return err })
	d.ask("Get", func() error { _, err := be.Get(ctx, workflow.RunRef{ID: nr.ID}); return err })
	d.ask("Get: by its key", func() error { _, err := be.Get(ctx, workflow.RunRef{Flow: "plan", Key: nr.Key}); return err })
	d.ask("View", func() error { _, err := be.View(ctx, nr.ID); return err })
}

// family is a run with a child, and the starts and ends in the app's own transaction.
func (d *day) family() {
	ctx, be := d.ctx, d.be
	p := planRun()
	d.inTx("StartTx", func(tx *sql.Tx) error { _, err := be.StartTx(ctx, tx, p); return err })
	pc := d.claim()
	putChildCall(d.t, ctx, be, pc, "kid#0", journal.KindCall)
	d.create("Create: a child", childRun(pc, "kid#0", "kid-"+string(p.ID), 0, 0))
	d.settle("Settle: a child ends", d.claim(), doneSettle)
	d.inTx("SettleTx", func(tx *sql.Tx) error {
		done := doneSettle
		done.Run = p.ID
		_, err := be.SettleTx(ctx, tx, pc.Lease, done)
		return err
	})
	d.inTx("GetTx", func(tx *sql.Tx) error { _, err := be.GetTx(ctx, tx, workflow.RunRef{ID: p.ID}); return err })
}

func (d *day) operators() {
	ctx, be := d.ctx, d.be
	mine := map[string]string{"day": string(journal.NewRunID())}
	live := planRun()
	live.DueAt, live.Labels = time.Now().Add(time.Hour), mine
	d.create("Create", live)
	d.ask("Versions", func() error { _, err := be.Versions(ctx); return err })
	d.ask("Lacked", func() error {
		_, err := be.Lacked(ctx, backend.LackedQuery{Flows: []string{"plan"}, Before: time.Now().Add(-time.Second)})
		return err
	})
	d.ask("Query", func() error { _, err := be.Query(ctx, backend.RunQuery{Flow: "plan", Limit: 5}); return err })
	d.ask("Live", func() error { _, err := be.Live(ctx, "plan", 1, 10); return err })
	d.ask("Done", func() error { _, err := be.Done(ctx, "plan", 1, 10); return err })
	d.ask("Move", func() error { return be.Move(ctx, live.ID, 2) })
	d.ask("MoveMatching", func() error {
		n, err := be.MoveMatching(ctx, backend.MoveFilter{Flow: "plan", Pin: 2}, 3, 10)
		if err == nil && n != 1 {
			err = errors.New("moved " + strconv.Itoa(n) + " runs, want 1")
		}
		return err
	})
	d.ask("CancelMatching", func() error {
		n, _, err := be.CancelMatching(ctx, backend.RunQuery{Flow: "plan", Labels: mine, Limit: 10})
		if err == nil && n != 1 {
			err = errors.New("cancelled " + strconv.Itoa(n) + " runs, want 1")
		}
		return err
	})
	var v backend.FlowVersions
	d.ask("FlowVersion", func() (err error) { v, err = be.FlowVersion(ctx, backend.FlowVersionOp{Flow: "plan"}); return err })
	d.ask("FlowVersion: a change", func() error {
		_, err := be.FlowVersion(ctx, backend.FlowVersionOp{Flow: "plan", Change: true, Rev: v.Rev, Mode: backend.ModeSet, Current: 1, By: "me", Reason: "test"})
		return err
	})
	d.ask("SetLimit", func() error { return be.SetLimit(ctx, "live", backend.MaxRuns(1)) })
	for _, t := range []backend.PauseTarget{{Flow: "plan"}, {}} {
		d.ask("SetPaused", func() error { return be.SetPaused(ctx, t, true) })
		d.ask("Paused", func() error { _, err := be.Paused(ctx); return err })
		d.ask("SetPaused: off", func() error { return be.SetPaused(ctx, t, false) })
	}
	d.ask("Heartbeat", func() error { return be.Heartbeat(ctx, backend.NodeInfo{Node: "n2"}) })
	d.ask("Nodes", func() error { _, err := be.Nodes(ctx, time.Minute); return err })
	d.ask("Leave", func() error { return be.Leave(ctx, "n2") })
	d.ask("Prune", func() error { // of nothing: what there is ended just now
		old := time.Now().Add(-time.Hour)
		n, err := be.Prune(ctx, backend.PruneRequest{Before: old, KeysBefore: old, N: 100})
		if err == nil && n != 0 {
			err = errors.New("something was pruned")
		}
		return err
	})
}

func (d *day) schedules() {
	ctx, be := d.ctx, d.be
	row := planSchedule("live", -time.Hour)
	d.ask("PutSchedule", func() error { return be.PutSchedule(ctx, row, true) })
	d.ask("SetSchedulePaused", func() error {
		return errors.Join(be.SetSchedulePaused(ctx, "plan", "live", true), be.SetSchedulePaused(ctx, "plan", "live", false))
	})
	d.ask("ListSchedules", func() error { _, err := be.ListSchedules(ctx); return err })
	d.ask("FireDue", func() error {
		due, err := be.FireDue(ctx, 10)
		if err == nil && (len(due) != 1 || due[0].Def.Name != "live") {
			err = errors.New(strconv.Itoa(len(due)) + " schedules are due, want 1")
		}
		if err == nil {
			row = due[0]
		}
		return err
	})
	d.ask("AsSeen", func() error {
		ok, err := be.AsSeen(ctx, row)
		if err == nil && !ok {
			err = errors.New("the schedule is not as it was read")
		}
		return err
	})
	d.ask("Advance", func() error {
		ok, err := be.Advance(ctx, row, row.Next.Add(2*time.Hour), row.Next, "r_tick")
		if err == nil && !ok {
			err = errors.New("the schedule moved on without us")
		}
		return err
	})
	d.ask("DeleteSchedule", func() error { return be.DeleteSchedule(ctx, "plan", "live") })
}

// methodsOf are the methods that took names.
func methodsOf(took map[string]int64) map[string]bool {
	out := map[string]bool{}
	for what := range took {
		m, _, _ := strings.Cut(what, ":")
		out[m] = true
	}
	return out
}

// No method of the backend sends more statements beside 100 things that are over or idle
// than beside 10. What grew by one for each made a store slower with every month of its
// life. The few that may grow say why. How many rows a statement reads is not seen here:
// planscale_test.go looks at that.
func TestNoMethodPaysForWhatIsOverOrIdle(t *testing.T) {
	for when, things := range map[string]map[string]thing{"over": overThings, "idle": idleThings} {
		for kind, th := range things {
			t.Run(when+"/"+kind, func(t *testing.T) {
				t.Parallel()
				enginetest.Each(t, func(t *testing.T, e enginetest.Engine) { daysBeside(t, e, kind, th) })
			})
		}
	}
}

// daysBeside compares a day beside a few things with one beside many.
func daysBeside(t *testing.T, e enginetest.Engine, kind string, th thing) {
	const few, many, slack = 10, 100, 2
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	loc := e.Loc(t)
	healthy := e.Open(t, loc)
	counted, n := countedStore(t, e, healthy, loc)
	made := 0
	beside := func(things int) map[string]int64 {
		for ; made < things; made++ {
			if err := th.add(ctx, healthy.Backend(), made+1); err != nil {
				t.Fatal(err)
			}
		}
		d := &day{t: t, ctx: ctx, be: counted, n: n, took: map[string]int64{}}
		d.run()
		d.family()
		d.operators()
		d.schedules()
		return d.took
	}
	beside(1) // the first day writes the flow and the worker
	a, b := beside(few), beside(many)
	for _, what := range slices.Sorted(maps.Keys(b)) {
		grew, may := b[what]-a[what], int64(slack)
		if strings.HasPrefix(what, "Claim") || what == "Lacked" {
			may += th.perClaim * (many - few)
		}
		if what == "SetPaused: off" {
			may += th.perUnpause * (many - few)
		}
		if grew > may {
			t.Errorf("%s took %d statements beside %d %s, and %d beside %d", what, a[what], few, kind, b[what], many)
		}
	}
	have := methodsOf(b)
	of := reflect.TypeFor[*sqlstore.Backend]()
	for i := range of.NumMethod() {
		if m := of.Method(i).Name; !have[m] && notInADay[m] == "" {
			t.Errorf("no day asks %s of the backend: add it, or say in notInADay why not", m)
		}
	}
}
