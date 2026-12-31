package engine_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// A worker that needs an ability its backend lacks takes no flow.
func TestNeedsRefusesABackendWithoutTheAbility(t *testing.T) {
	var n atomic.Int32
	fl := plain("needy", &n)
	eng := engine.New(noPrune{memory.New()})
	if err := eng.Worker(engine.Needs(backend.CapPrune)).Register(fl); !errors.Is(err, workflow.ErrUnsupported) {
		t.Fatalf("Register says %v, want ErrUnsupported", err)
	}
	if err := engine.New(memory.New()).Worker(engine.Needs(backend.CapPrune)).Register(fl); err != nil {
		t.Fatal(err)
	}
}

// forwardsHas says yes for the backend inside, but has only the methods every
// backend has.
type forwardsHas struct {
	backend.Backend
	inside *memory.Backend
}

func (f forwardsHas) Has(c backend.Capability) bool { return f.inside.Has(c) }

// Needs refuses a wrapper that claims what it cannot do, before the first run
// does.
func TestNeedsRefusesAWrapperWithoutTheMethods(t *testing.T) {
	var n atomic.Int32
	be := memory.New()
	for _, c := range []backend.Capability{backend.CapLimits, backend.CapQuery} {
		if err := engine.New(forwardsHas{be, be}).Worker(engine.Needs(c)).Register(plain("needy", &n)); !errors.Is(err, workflow.ErrUnsupported) {
			t.Errorf("%s: Register says %v, want ErrUnsupported", c, err)
		}
	}
}

// A kept key names its pruned run for as long after the run's end as KeptKeys
// says, whenever the prune came, and is free for a new run after it.
func TestKeptKeysEnd(t *testing.T) {
	r := newFakeRig(t, engine.KeptKeys(2*time.Hour))
	var n atomic.Int32
	fl := plain("keeper", &n)
	r.worker(r.eng, defs(fl))
	if _, err := fl.Start(r.ctx, r.eng, in{ID: "a"}, workflow.Key("k"), workflow.KeepKey()); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	prune := func() {
		t.Helper()
		if _, err := r.eng.Prune(r.ctx, r.fk.Now(), 10); err != nil {
			t.Fatal(err)
		}
	}
	r.advance(time.Hour)
	prune()
	if err := r.eng.Cancel(r.ctx, fl.Key("k")); !errors.Is(err, workflow.ErrRunEnded) {
		t.Fatalf("an hour after the end the key says %v, want ErrRunEnded", err)
	}
	r.advance(90 * time.Minute) // since the prune, which is less than KeptKeys
	prune()
	if err := r.eng.Cancel(r.ctx, fl.Key("k")); !errors.Is(err, workflow.ErrNotFound) {
		t.Fatalf("two and a half hours after the end the key says %v, want ErrNotFound", err)
	}
	if _, err := fl.Start(r.ctx, r.eng, in{ID: "a"}, workflow.Key("k")); err != nil {
		t.Fatalf("a new run under the key: %v", err)
	}
}

// A saved call made from a goroutine of the body's own fails the run. A test
// binary has the check on by itself, so this does not show that the option turns it on.
func TestCheckGoroutines(t *testing.T) {
	r := newRig(t, engine.CheckGoroutines())
	fl := workflow.Define("strays", func(ctx workflow.Ctx, _ in) (out, error) {
		got := make(chan error)
		go func() {
			_, err := workflow.Run(ctx, "a", func(context.Context) (int, error) { return 1, nil })
			got <- err
		}()
		return out{}, <-got
	})
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(r.ctx); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("the run ended with %v, want ErrMisuse", err)
	}
}

// A schedule tick of a flow with a default queue goes to that queue, where
// a worker serving only that queue claims it.
func TestScheduleTickTakesDefaultQueue(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("def-tick", workflow.Queue("emails"))
	w := r.eng.Worker(engine.Queues("emails"))
	if err := w.Register(fl); err != nil {
		t.Fatal(err)
	}
	if err := w.Schedule(workflow.Schedule(fl, "beat", everyMinute, in{ID: "x"})); err != nil {
		t.Fatal(err)
	}
	r.run(w)
	r.idle(r.eng)
	r.advance(time.Minute)
	r.advance(time.Second)
	runs := r.runsOf("def-tick")
	if len(runs) != 1 {
		t.Fatalf("%d runs for one tick", len(runs))
	}
	if runs[0].Queue != "emails" || runs[0].Status != journal.RunDone {
		t.Fatalf("tick run on queue %q is %s, want queue emails, done", runs[0].Queue, runs[0].Status)
	}
}

// A Ref start takes the flow's default queue from the flow row; a queue
// named at the start wins.
func TestRefStartTakesDefaultQueue(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("def-ref", workflow.Queue("emails"))
	r.worker(r.eng, defs(fl), engine.Queues("emails"))
	r.idle(r.eng) // the first claim writes the flow row
	ref := workflow.Ref[in, out]("def-ref")
	h, err := ref.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	if row, err := r.eng.Get(r.ctx, h.Ref()); err != nil || row.Queue != "emails" || row.Status != journal.RunDone {
		t.Fatalf("ref run: queue %q, %s, %v; want queue emails, done", row.Queue, row.Status, err)
	}
	h2, err := ref.Start(r.ctx, r.eng, in{ID: "b"}, workflow.Queue("other"))
	if err != nil {
		t.Fatal(err)
	}
	if row, err := r.eng.Get(r.ctx, h2.Ref()); err != nil || row.Queue != "other" {
		t.Fatalf("ref run with its own queue: %q, %v", row.Queue, err)
	}
}

// A Ref start of a flow with SkipWhenFull is refused, naming the flow, and
// so is one of a flow no worker has served yet.
func TestRefStartRefusals(t *testing.T) {
	r := newFakeRig(t)
	_, err := workflow.Ref[in, out]("def-none").Start(r.ctx, r.eng, in{ID: "a"})
	if !errors.Is(err, workflow.ErrUnsupported) || !strings.Contains(err.Error(), "def-none") {
		t.Fatalf("ref start of an unserved flow: %v, want ErrUnsupported and its name", err)
	}
	fl := tickFlow("def-skip").LimitBy(1, func(in) string { return "def-skip:k" }, workflow.SkipWhenFull())
	r.worker(r.eng, defs(fl))
	r.idle(r.eng)
	_, err = workflow.Ref[in, out]("def-skip").Start(r.ctx, r.eng, in{ID: "a"})
	if !errors.Is(err, workflow.ErrUnsupported) || !strings.Contains(err.Error(), "def-skip") {
		t.Fatalf("ref start of a SkipWhenFull flow: %v, want ErrUnsupported and its name", err)
	}
	if runs := r.runsOf("def-skip"); len(runs) != 0 {
		t.Fatalf("a refused start made %d runs", len(runs))
	}
}

// A run refused while MaxOf answers MaxRuns(0) is admitted once the app raises
// the cap, with no SetLimit and no slot given back.
func TestMaxOfRaisedAdmitsWithoutSetLimit(t *testing.T) {
	r := newFakeRig(t)
	var open atomic.Bool
	answer := func(context.Context, string) (backend.Limit, error) {
		if open.Load() {
			return backend.MaxRuns(1), nil
		}
		return backend.MaxRuns(0), nil
	}
	fl := tickFlow("def-maxof").LimitBy(5, func(in) string { return "plan:a" })
	r.worker(r.eng, defs(fl), engine.MaxOf("plan:", answer))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	if s := r.status(h.Ref()); s != journal.RunQueued {
		t.Fatalf("under MaxRuns(0) the run is %s, want queued", s)
	}
	open.Store(true)
	for range 4 {
		r.advance(15 * time.Second)
	}
	if s := r.status(h.Ref()); s != journal.RunDone {
		t.Fatalf("after MaxOf raised the cap the run is %s, want done", s)
	}
}

// A nil option is passed over: an app may keep an option in a variable and set it
// only when it needs it.
func TestANilOptionIsPassedOver(t *testing.T) {
	var (
		clocked memory.Option
		logged  engine.Option
		slots   engine.WorkerOption
	)
	eng := engine.New(memory.New(clocked), logged, engine.Node("n"))
	if w := eng.Worker(slots, engine.Slots(1)); w == nil {
		t.Fatal("no worker")
	}
}

// An app that has no metrics, no codec or no rule of its own may give the nil it
// has: every such option is then the option not given.
func TestANilValueIsTheOptionNotGiven(t *testing.T) {
	r := newRig(t)
	eng := r.engineOn(r.be, engine.Clock(nil), engine.Codec(nil), engine.Errors(nil), engine.Observe(nil), engine.Hook(workflow.Hooks{}),
		engine.InterceptStart(nil, nil))
	outside := toldCount{}
	fl := tickFlow("nils").LimitBy(1, func(in) string { return "nils:k" })
	r.worker(eng, defs(fl), engine.MaxOf("nils:", nil), engine.HeldOutside(func(context.Context, string) (int, error) {
		outside.Add(1)
		return 0, nil
	}), engine.HeldOutside(nil))
	h, err := fl.Start(r.ctx, eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(r.ctx); err != nil {
		t.Fatal(err)
	}
	if outside.Load() == 0 {
		t.Error("the nil HeldOutside took the place of the one before it")
	}
	if log := r.log.String(); strings.Contains(log, "panic") {
		t.Errorf("a nil was called:\n%s", log)
	}
}

// A program whose settings are not set still runs its flows, and a worker of
// Queues("") takes the runs that name no queue and no others.
func TestZeroOptionsStillRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	eng := engine.New(memory.New(), engine.Logger(nil), engine.Lease(0), engine.Poll(0), engine.Grace(0), engine.GiveBackDelay(0))
	worker := eng.Worker(engine.Slots(0), engine.LiveWithin(0), engine.UnservedAfter(0), engine.Queues(""))
	hello := workflow.Define("hello", func(_ workflow.Ctx, who string) (string, error) { return "hello " + who, nil })
	if err := worker.Register(hello); err != nil {
		t.Fatal(err)
	}
	go func() { _ = worker.Start(ctx) }()
	other, err := hello.Start(ctx, eng, "nobody", workflow.Queue("photos"))
	if err != nil {
		t.Fatal(err)
	}
	h, err := hello.Start(ctx, eng, "alice")
	if err != nil {
		t.Fatal(err)
	}
	if out, err := h.Result(ctx); err != nil || out != "hello alice" {
		t.Fatalf("%q, %v", out, err)
	}
	if in, err := other.Info(ctx); err != nil || in.Status != workflow.StatusQueued {
		t.Errorf("the run of another queue is %s, %v", in.Status, err)
	}
}

// A Ref that names a version takes the flow's queue and its SkipWhenFull from
// the flow row too, as one that names none does: it knows neither.
func TestRefOfAVersionTakesTheDefaults(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("def-ref-v", workflow.Queue("emails"))
	skips := tickFlow("def-skip-v").LimitBy(1, func(in) string { return "def-skip-v:k" }, workflow.SkipWhenFull())
	r.worker(r.eng, defs(fl), engine.Queues("emails"))
	r.worker(r.eng, defs(skips))
	r.idle(r.eng)
	ref := workflow.Ref[in, out]("def-ref-v", workflow.Version(1))
	h, err := ref.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if row, err := r.eng.Get(r.ctx, h.Ref()); err != nil || row.Queue != "emails" {
		t.Errorf("queue %q, %v; want emails, the only queue its worker serves", row.Queue, err)
	}
	h, err = ref.Start(r.ctx, r.eng, in{ID: "b"}, workflow.Queue("other"))
	if err != nil {
		t.Fatal(err)
	}
	if row, err := r.eng.Get(r.ctx, h.Ref()); err != nil || row.Queue != "other" {
		t.Errorf("with a queue of its own: %q, %v", row.Queue, err)
	}
	if _, err := workflow.Ref[in, out]("def-skip-v", workflow.Version(1)).Start(r.ctx, r.eng, in{ID: "a"}); !errors.Is(err, workflow.ErrUnsupported) {
		t.Errorf("a flow with SkipWhenFull: %v, want ErrUnsupported, since nobody can judge it here", err)
	}
	// a version no worker has served has no defaults, and is no error: the run waits for its worker
	for _, flow := range []string{"def-ref-v", "def-none-v"} {
		h, err := workflow.Ref[in, out](flow, workflow.Version(7)).Start(r.ctx, r.eng, in{ID: "c"})
		if err != nil {
			t.Fatalf("%s, a version nobody serves: %v", flow, err)
		}
		if row, err := r.eng.Get(r.ctx, h.Ref()); err != nil || row.Queue != "" || row.Pin != 7 {
			t.Errorf("%s, a version nobody serves: queue %q, version %d, %v", flow, row.Queue, row.Pin, err)
		}
	}
}

// A run that waits to try a call again says which try is next, and of how many
// only when its policy names a number.
func TestWaitingForARetry(t *testing.T) {
	for want, policy := range map[string]workflow.RetryPolicy{
		"retry 2 of 5 at 2027-03-01T09:01:00Z": {Attempts: 5, Initial: time.Minute},
		"retry 2 at 2027-03-01T09:01:00Z":      {Until: time.Hour, Initial: time.Minute},
	} {
		r := newFakeRig(t)
		fl := workflow.Define("tries", func(ctx workflow.Ctx, _ in) (int, error) {
			return workflow.Run(ctx, "ask", func(context.Context) (int, error) { return 0, errors.New("busy") }, workflow.Retry(policy))
		})
		r.worker(r.eng, defs(fl))
		h, err := fl.Start(r.ctx, r.eng, in{})
		if err != nil {
			t.Fatal(err)
		}
		r.idle(r.eng)
		if info, err := h.Info(r.ctx); err != nil || info.WaitingFor != want {
			t.Errorf("it waits for %q (%v), want %q", info.WaitingFor, err, want)
		}
	}
}

// The empty key of a limit is a key like any other: runs that give it share one limit,
// and SetLimit and MaxOf know it.
func TestAnEmptyLimitKeyIsAKey(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("empty-key").LimitBy(5, func(v in) string { return strings.TrimPrefix(v.ID, "guest") })
	if err := r.eng.SetLimit(r.ctx, "", backend.MaxRuns(0)); err != nil {
		t.Fatal(err)
	}
	var asked atomic.Bool
	r.worker(r.eng, defs(fl), engine.MaxOf("", func(_ context.Context, key string) (backend.Limit, error) {
		if key == "" {
			asked.Store(true)
			return backend.MaxRuns(0), nil
		}
		return backend.MaxRuns(5), nil
	}))
	want := map[string]journal.RunStatus{"guest": journal.RunQueued, "alice": journal.RunDone}
	refs := map[string]workflow.RunRef{}
	for id := range want {
		h, err := fl.Start(r.ctx, r.eng, in{ID: id})
		if err != nil {
			t.Fatal(err)
		}
		refs[id] = h.Ref()
	}
	r.idle(r.eng)
	for id, s := range want {
		if got := r.status(refs[id]); got != s {
			t.Errorf("the run of %s is %s, want %s", id, got, s)
		}
	}
	if !asked.Load() {
		t.Error("MaxOf was not asked for the empty key")
	}
}
