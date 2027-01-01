package libtest_test

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/undo"
)

// The tests here play two pieces of advice of the docs together, where each is right and both may be
// wrong. They hold what the docs say of the pair.

// office is an engine on memory with a clock that the test moves, and one worker.
type office struct {
	t   *testing.T
	ctx context.Context
	clk *clock.Fake
	be  *memory.Backend
	eng *engine.Engine
}

// newOffice takes schedules and options of the engine.
func newOffice(t *testing.T, flows []workflow.Definition, with ...any) *office {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	o := &office{t: t, ctx: ctx, clk: clock.NewFake(time.Date(2027, 3, 1, 9, 0, 30, 0, time.UTC))}
	o.be = memory.New(memory.WithClock(o.clk))
	opts := []engine.Option{engine.Clock(o.clk), engine.Logger(slog.New(slog.DiscardHandler))}
	var schedules []workflow.ScheduleDef
	for _, x := range with {
		switch x := x.(type) {
		case engine.Option:
			opts = append(opts, x)
		case workflow.ScheduleDef:
			schedules = append(schedules, x)
		}
	}
	o.eng = engine.New(o.be, opts...)
	w := o.eng.Worker()
	o.must(w.Register(flows...))
	o.must(w.Schedule(schedules...))
	ended := make(chan error, 1)
	go func() { ended <- w.Start(ctx) }()
	t.Cleanup(func() { cancel(); <-ended })
	o.idle()
	return o
}

func (o *office) must(err error) {
	o.t.Helper()
	if err != nil {
		o.t.Fatal(err)
	}
}

func (o *office) idle() { o.t.Helper(); o.must(o.eng.Idle(o.ctx)) }

// pass lets d go by in steps.
func (o *office) pass(d, step time.Duration) {
	o.t.Helper()
	for ; d > 0; d -= step {
		o.clk.Advance(min(d, step))
		o.idle()
	}
}

func (o *office) status(ref workflow.RunRef) workflow.RunStatus {
	o.t.Helper()
	row, err := o.eng.Get(o.ctx, ref)
	o.must(err)
	return row.Status
}

func (o *office) countRuns(flow string) int {
	o.t.Helper()
	p, err := o.eng.Query(o.ctx, backend.RunQuery{Flow: flow})
	o.must(err)
	return len(p.Runs)
}

// line is a service that answers some of its callers and not the others.
type line struct {
	mu    sync.Mutex
	down  map[string]bool
	tries map[string]int
	no    string // who gets a clear no
}

func (*line) Name() string { return "line" }
func (*line) Keyed() bool  { return true }
func (l *line) Run(_ context.Context, who string) (string, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.tries == nil {
		l.tries = map[string]int{}
	}
	l.tries[who]++
	if who == l.no {
		return "", workflow.Permanent(errors.New("no"))
	}
	if l.down[who] {
		return "", errors.New("no answer")
	}
	return who, nil
}

func (l *line) asked(who string) int { l.mu.Lock(); defer l.mu.Unlock(); return l.tries[who] }
func (l *line) up(who string)        { l.mu.Lock(); defer l.mu.Unlock(); delete(l.down, who) }

func patient(until time.Duration) workflow.RetryOption {
	return workflow.Retry(workflow.RetryPolicy{Initial: time.Hour, Max: 6 * time.Hour, Until: until})
}

const month = 30 * 24 * time.Hour

// A run keeps its place under a limit between two tries. So with a limit for one service and a long
// Retry, a call that gets no answer holds up all others, unless it gives the place back meanwhile.
func TestALimitIsHeldBetweenTwoTries(t *testing.T) {
	for _, releases := range []bool{false, true} {
		l := &line{down: map[string]bool{"a": true}}
		var opts []workflow.LimitOption
		if releases {
			opts = append(opts, workflow.ReleaseWhileWaiting())
		}
		fl := workflow.Define("call-line", func(ctx workflow.Ctx, who string) (string, error) {
			return workflow.Do(ctx, "ask", l, who, patient(month))
		}).
			LimitBy(1, func(string) string { return "line" }, opts...)
		o := newOffice(t, []workflow.Definition{fl})
		for _, who := range []string{"a", "b"} {
			_, err := fl.Start(o.ctx, o.eng, who)
			o.must(err)
			o.idle()
		}
		if got := l.asked("b") == 1; got != releases {
			t.Errorf("gives its place back %v: b was asked %d times beside a, which waits for its next try", releases, l.asked("b"))
		}
	}
}

// A pause that lasts longer than the Until of a call ends it: no try is made after the pause.
func TestAPauseLongerThanAnUntilEndsTheCall(t *testing.T) {
	for _, paused := range []bool{false, true} {
		l := &line{down: map[string]bool{"a": true}}
		fl := workflow.Define("paused-line", func(ctx workflow.Ctx, who string) (string, error) {
			return workflow.Do(ctx, "ask", l, who, workflow.Retry(workflow.RetryPolicy{Initial: 10 * time.Minute, Max: 10 * time.Minute, Until: time.Hour}))
		})
		o := newOffice(t, []workflow.Definition{fl})
		h, err := fl.Start(o.ctx, o.eng, "a")
		o.must(err)
		o.idle()
		target := backend.PauseTarget{Flow: fl.Name()}
		if paused {
			o.must(o.eng.Pause(o.ctx, target))
		}
		o.pass(40*time.Minute-time.Second, 10*time.Minute)
		l.up("a") // the service is back in time
		o.pass(40*time.Minute, 10*time.Minute)
		if paused {
			o.must(o.eng.Unpause(o.ctx, target))
			o.idle()
		}
		want := workflow.StatusDone
		if paused {
			want = workflow.StatusFailed
		}
		if got := o.status(h.Ref()); got != want || paused && l.asked("a") != 1 {
			t.Errorf("paused %v: the run is %s after %d tries, want %s", paused, got, l.asked("a"), want)
		}
	}
}

// failedSale is a sale that charged and then failed, and the undo of its charge.
func failedSale(name string, l *ledger) (workflow.Flow[string, string], []undo.Action) {
	card := service{"card", l}
	a, _ := undo.Undoable(card)
	return workflow.Define(name, func(ctx workflow.Ctx, order string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", card, order); err != nil {
			return "", err
		}
		return "", errors.New("out of stock")
	}), []undo.Action{a}
}

// A failed run stays until somebody cancels it. From then on the retention deletes it, also when its
// charge was not given back.
func TestACancelledRunIsDeletedWithItsCharge(t *testing.T) {
	var l ledger
	sell, actions := failedSale("sale-to-prune", &l)
	o := newOffice(t, []workflow.Definition{sell})
	h, err := sell.Start(o.ctx, o.eng, "o1")
	o.must(err)
	o.pass(2*month, month)
	prune := func() int {
		n, err := o.eng.Prune(o.ctx, o.clk.Now().Add(-month), 10)
		o.must(err)
		return n
	}
	if n := prune(); n != 0 {
		t.Fatalf("a failed run was pruned: %d", n)
	}
	o.must(h.Cancel(o.ctx))
	o.pass(month+time.Hour, month)
	if n := prune(); n != 1 {
		t.Fatalf("pruned %d, want the cancelled one", n)
	}
	if _, err := undo.Run(o.ctx, o.be.Inline(), h.Ref().ID, actions); !errors.Is(err, workflow.ErrNotFound) || len(l.list()) != 0 {
		t.Errorf("undo: %v; given back %v", err, l.list())
	}
}

// undo.Run in an action with a Retry of weeks: when it needs a person it says so at each try, and
// the run stands as waiting, in no list of failures. With a Retry of an hour it fails, and is there.
func TestAnUndoThatNeedsAPersonIsNotTriedForWeeks(t *testing.T) {
	for until, want := range map[time.Duration]workflow.RunStatus{month: workflow.StatusWaiting, 90 * time.Minute: workflow.StatusFailed} {
		var l ledger
		sell, _ := failedSale("sale-to-ask", &l)
		var be *memory.Backend
		back := workflow.Define("give-back", func(ctx workflow.Ctx, id workflow.RunID) (string, error) {
			return workflow.Run(ctx, "undo", func(ctx context.Context) (string, error) {
				_, err := undo.Run(ctx, be.Inline(), id, nil) // no action is given for the charge
				return "", err
			}, patient(until))
		})
		o := newOffice(t, []workflow.Definition{sell, back})
		be = o.be
		sold, err := sell.Start(o.ctx, o.eng, "o1")
		o.must(err)
		o.idle()
		h, err := back.Start(o.ctx, o.eng, sold.Ref().ID)
		o.must(err)
		o.pass(48*time.Hour, 6*time.Hour)
		if got := o.status(h.Ref()); got != want {
			t.Errorf("tried for %v: after two days the run is %s, want %s", until, got, want)
		}
	}
}

// A hook hears of a call that is tried again and again, and of a clear no, while the run still waits
// for the slowest branch and is in no list of failures.
func TestAHookTellsOfARefundThatDoesNotGetThrough(t *testing.T) {
	var mu sync.Mutex
	var told []string
	hook := workflow.Hooks{After: func(_ context.Context, c journal.CallInfo, r journal.CallResult) {
		if r.Err != nil && (c.Try == 9 || workflow.IsPermanent(r.Err)) {
			mu.Lock()
			defer mu.Unlock()
			told = append(told, c.Key)
		}
	}}
	l := &line{down: map[string]bool{"slow": true}, no: "refused"}
	fl := workflow.Define("two-refunds", func(ctx workflow.Ctx, _ string) (string, error) {
		var all []*workflow.Future[string]
		for _, who := range []string{"slow", "refused"} {
			all = append(all, workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return workflow.Do(ctx, who, l, who, patient(month)) }))
		}
		var err error
		for _, f := range all {
			_, failed := f.Get(ctx)
			err = errors.Join(err, failed)
		}
		return "", err
	})
	o := newOffice(t, []workflow.Definition{fl}, engine.Hook(hook))
	h, err := fl.Start(o.ctx, o.eng, "x")
	o.must(err)
	o.pass(4*24*time.Hour, 6*time.Hour)
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(told, []string{"refused#0", "slow#0"}) || o.status(h.Ref()) != workflow.StatusWaiting {
		t.Errorf("told of %v, and the run is %s", told, o.status(h.Ref()))
	}
}

// A kept key stays taken after a cancel, so the new run for the same order needs another key. The
// answer is ErrExists, with the cancelled run.
func TestANewRunAfterACancelNeedsAnotherKey(t *testing.T) {
	var l ledger
	sell, actions := failedSale("sale-with-key", &l)
	o := newOffice(t, []workflow.Definition{sell})
	h, err := sell.Start(o.ctx, o.eng, "o1", workflow.Key("order-1"), workflow.KeepKey())
	o.must(err)
	o.idle()
	o.must(h.Cancel(o.ctx))
	if _, err := undo.Run(o.ctx, o.be.Inline(), h.Ref().ID, actions); err != nil {
		t.Fatal(err)
	}
	again, err := sell.Start(o.ctx, o.eng, "o1", workflow.Key("order-1"), workflow.KeepKey())
	if !errors.Is(err, workflow.ErrExists) || again.Ref().ID != h.Ref().ID || o.status(again.Ref()) != workflow.StatusCancelled {
		t.Errorf("the same key: %v, run %s", err, again.Ref().ID)
	}
	if _, err := sell.Start(o.ctx, o.eng, "o1", workflow.Key("order-1/2"), workflow.KeepKey()); err != nil {
		t.Errorf("another key: %v", err)
	}
}

// While a detached child works, its parent is not undone. A flow started in a Do is no child.
func TestADetachedChildHoldsUpTheUndo(t *testing.T) {
	for _, detached := range []bool{true, false} {
		var l ledger
		card := service{"card", &l}
		a, _ := undo.Undoable(card)
		mails := workflow.Define("mails", func(ctx workflow.Ctx, _ string) (string, error) { return "", workflow.Sleep(ctx, "year", 12*month) })
		var eng *engine.Engine
		sell := workflow.Define("sale-with-mails", func(ctx workflow.Ctx, order string) (string, error) {
			if _, err := workflow.Do(ctx, "charge", card, order); err != nil {
				return "", err
			}
			if detached {
				_, err := workflow.Spawn(ctx, "mails", mails, []string{order}, workflow.Detach())
				return "sold", err
			}
			_, err := workflow.Do(ctx, "mails", starter{func(ctx context.Context) error { _, err := mails.Start(ctx, eng, order); return err }}, order)
			return "sold", err
		})
		o := newOffice(t, []workflow.Definition{sell, mails})
		eng = o.eng
		h, err := sell.Start(o.ctx, o.eng, "o1")
		o.must(err)
		o.idle()
		_, err = undo.Run(o.ctx, o.be.Inline(), h.Ref().ID, []undo.Action{a}, undo.Skip("mails#0"))
		if detached && !errors.Is(err, undo.ErrNotStopped) || !detached && err != nil || (len(l.list()) == 1) == detached {
			t.Errorf("detached %v: %v; given back %v", detached, err, l.list())
		}
	}
}

// starter is an action that starts another flow.
type starter struct{ start func(context.Context) error }

func (starter) Name() string                                        { return "start" }
func (starter) Keyed() bool                                         { return true }
func (s starter) Run(ctx context.Context, _ string) (string, error) { return "", s.start(ctx) }

// A cancel of all failed runs takes those of an undo that failed too. Then undo.Run stops there.
func TestACancelOfAllFailedRunsTakesAnUndo(t *testing.T) {
	sell := workflow.Define("sale-to-clean", func(ctx workflow.Ctx, order string) (string, error) {
		return workflow.Do(ctx, "charge", &shutDesk{}, order)
	})
	desk := &shutDesk{shut: true}
	a, _ := undo.Undoable(desk)
	o := newOffice(t, []workflow.Definition{sell})
	h, err := sell.Start(o.ctx, o.eng, "o1")
	o.must(err)
	o.idle()
	if _, err := undo.Run(o.ctx, o.be.Inline(), h.Ref().ID, []undo.Action{a}); err == nil {
		t.Fatal("the desk is shut")
	}
	if _, err := o.eng.CancelMatching(o.ctx, backend.RunQuery{Statuses: []workflow.RunStatus{workflow.StatusFailed}}); err != nil {
		t.Fatal(err)
	}
	desk.shut = false
	_, err = undo.Run(o.ctx, o.be.Inline(), h.Ref().ID, []undo.Action{a})
	plan, perr := undo.Plan(o.ctx, o.be.Inline(), h.Ref().ID, []undo.Action{a})
	if err == nil || perr != nil || len(plan.Effects) != 1 || plan.Effects[0].Stuck == "" || desk.back != 0 {
		t.Errorf("undo: %v; the plan %+v, %v; given back %d times", err, plan, perr, desk.back)
	}
}

type shutDesk struct {
	shut bool
	back int
}

func (*shutDesk) Name() string                                { return "desk" }
func (*shutDesk) Keyed() bool                                 { return true }
func (*shutDesk) CanUndo() bool                               { return true }
func (*shutDesk) Run(context.Context, string) (string, error) { return "ch_1", nil }
func (d *shutDesk) Undo(_ context.Context, _, _ string) error {
	if d.shut {
		return errors.New("the desk is shut")
	}
	d.back++
	return nil
}

// A pause of a flow does not pause its schedule: each tick starts its run, and all of them go on at the
// Unpause. With SkipIfRunning there is one, and after PauseSchedule none but what the misfire policy gives.
func TestThePauseOfAFlowLeavesItsSchedule(t *testing.T) {
	for name, opts := range map[string][]workflow.ScheduleOption{"each tick": nil, "skip if running": {workflow.SkipIfRunning()}} {
		fl := workflow.Define("each-minute", func(workflow.Ctx, string) (string, error) { return "", nil })
		o := newOffice(t, []workflow.Definition{fl}, workflow.Schedule(fl, "m", cron.Spec{Expr: "* * * * *"}, "x", opts...))
		o.must(o.eng.Pause(o.ctx, backend.PauseTarget{Flow: fl.Name()}))
		before := o.countRuns(fl.Name())
		o.pass(time.Hour, time.Minute)
		want := 60
		if opts != nil {
			want = 1
		}
		if got := o.countRuns(fl.Name()) - before; got != want {
			t.Errorf("%s: %d runs wait for the Unpause, want %d", name, got, want)
		}
	}
}

// FireAll and SkipIfRunning in one schedule: a missed tick that comes while the run of the one before
// still works is skipped for good.
func TestFireAllWithSkipIfRunningLosesTicks(t *testing.T) {
	for _, skips := range []bool{false, true} {
		opts := []workflow.ScheduleOption{workflow.Misfire(workflow.FireAll, 0)}
		if skips {
			opts = append(opts, workflow.SkipIfRunning())
		}
		fl := workflow.Define("invoices", func(ctx workflow.Ctx, _ string) (string, error) { return "", workflow.Sleep(ctx, "work", time.Hour) })
		o := newOffice(t, []workflow.Definition{fl}, workflow.Schedule(fl, "night", cron.Spec{Expr: "0 2 * * *"}, "x", opts...))
		o.pass(72*time.Hour, 72*time.Hour) // nobody works for three days
		want := 3
		if skips {
			want = 1
		}
		if got := o.countRuns(fl.Name()); got != want {
			t.Errorf("skips %v: %d nights have a run, want %d", skips, got, want)
		}
	}
}

// A limit is full when as many runs are queued as may run, also those for next month.
func TestSkipWhenFullCountsARunOfNextMonth(t *testing.T) {
	fl := workflow.Define("one-at-a-time", func(workflow.Ctx, string) (string, error) { return "", nil }).LimitBy(1, func(string) string { return "one" }, workflow.SkipWhenFull())
	o := newOffice(t, []workflow.Definition{fl})
	_, err := fl.Start(o.ctx, o.eng, "later", workflow.At(o.clk.Now().Add(month)))
	o.must(err)
	if _, err := fl.Start(o.ctx, o.eng, "now"); !errors.Is(err, workflow.ErrSkipped) {
		t.Errorf("with a run for next month: %v, want ErrSkipped", err)
	}
}

// A run between two tries still counts as running for SkipIfRunning.
func TestSkipIfRunningCountsARunBetweenTwoTries(t *testing.T) {
	l := &line{down: map[string]bool{"x": true}}
	fl := workflow.Define("nightly", func(ctx workflow.Ctx, who string) (string, error) {
		return workflow.Do(ctx, "ask", l, who, patient(month))
	})
	o := newOffice(t, []workflow.Definition{fl}, workflow.Schedule(fl, "night", cron.Spec{Expr: "0 2 * * *"}, "x", workflow.SkipIfRunning()))
	o.pass(5*24*time.Hour, 6*time.Hour)
	if got := o.countRuns(fl.Name()); got != 1 {
		t.Errorf("%d runs in five nights, want the first alone", got)
	}
}
