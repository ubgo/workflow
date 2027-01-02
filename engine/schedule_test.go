package engine_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/engine/versions"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/workflowtest"
)

// Two workers on one backend fire each tick once.
func TestScheduleOncePerTick(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("sch-once")
	s := workflow.Schedule(fl, "beat", everyMinute, in{ID: "x"})
	eng2 := r.engine()
	r.scheduled(r.eng, fl, s)
	r.scheduled(eng2, fl, s)
	r.idle(eng2)
	for range 5 {
		r.fk.Advance(time.Minute)
		r.idle(r.eng)
		r.idle(eng2)
	}
	runs := r.runsOf("sch-once")
	ticks := map[time.Time]bool{}
	for _, run := range runs {
		if ticks[run.Tick] {
			t.Fatalf("tick %v started twice", run.Tick)
		}
		ticks[run.Tick] = true
		if run.Status != journal.RunDone {
			t.Fatalf("tick run %s is %s", run.ID, run.Status)
		}
	}
	if len(runs) != 5 {
		t.Fatalf("%d runs for 5 ticks", len(runs))
	}
}

type noteTime struct{}

func (noteTime) Name() string                                           { return "sch-note" }
func (noteTime) Run(_ context.Context, at time.Time) (time.Time, error) { return at, nil }

// The body reads the planned time of its tick, and so does a replay of its
// exported history: here the time is the input of a saved call.
func TestTheBodyReadsItsTick(t *testing.T) {
	r := newFakeRig(t)
	fl := workflow.Define("sch-tick", func(ctx workflow.Ctx, _ in) (time.Time, error) {
		return workflow.Do(ctx, "note", noteTime{}, workflow.Info(ctx).Tick)
	})
	r.scheduled(r.eng, fl, workflow.Schedule(fl, "beat", cron.Spec{Expr: "0 * * * *", Loc: time.FixedZone("east", 2*3600)}, in{ID: "x"}))
	r.idle(r.eng)
	r.advance(90 * time.Minute) // half an hour late: the clock would say another time
	runs := r.runsOf("sch-tick")
	if len(runs) != 1 || !runs[0].Tick.Equal(epoch.Add(time.Hour)) {
		t.Fatalf("runs %+v", runs)
	}
	ref := workflow.RunRef{Flow: "sch-tick", ID: runs[0].ID}
	if got, err := fl.Attach(r.eng, ref).Result(r.ctx); err != nil || !got.Equal(runs[0].Tick) || got.Location() != time.UTC {
		t.Fatalf("the body read %v (%v), the run says %v", got, err, runs[0].Tick)
	}
	h, err := history.Read(r.ctx, r.eng.Backend(), ref)
	if err != nil || !h.Tick.Equal(runs[0].Tick) || h.Tick.Location() != time.UTC {
		t.Fatalf("the history says %v (%v)", h.Tick, err)
	}
	if d := workflowtest.Replay(r.ctx, []workflow.Definition{fl}, []workflowtest.History{h}); len(d) != 0 {
		t.Fatal(d)
	}
}

// The misfire policies over ticks nobody fired in time: the clock jumps
// from 09:00 to 14:30, so the ticks 10:00 to 14:00 are all late.
func TestScheduleMisfire(t *testing.T) {
	for _, tc := range []struct {
		name string
		opt  workflow.ScheduleOption
		want []int // the hours of the ticks fired
		jump time.Duration
	}{
		{"fire-once", workflow.Misfire(workflow.FireOnce, 0), []int{14}, 0},
		{"skip", workflow.Misfire(workflow.Skip, 0), nil, 0},
		{"fire-all", workflow.Misfire(workflow.FireAll, 0), []int{10, 11, 12, 13, 14}, 0},
		{"fire-all-window", workflow.Misfire(workflow.FireAll, 2*time.Hour), []int{13, 14}, 0},
		{"fire-once-window", workflow.Misfire(workflow.FireOnce, 10*time.Minute), nil, 0},
		// 10:00 missed, 11:00 on time: one run, the newest
		{"fire-once-missed-and-on-time", workflow.Misfire(workflow.FireOnce, 0), []int{11}, 2*time.Hour + 30*time.Second},
	} {
		if tc.jump == 0 {
			tc.jump = 5*time.Hour + 30*time.Minute
		}
		t.Run(tc.name, func(t *testing.T) {
			r := newFakeRig(t)
			fl := tickFlow("sch-mis")
			r.scheduled(r.eng, fl, workflow.Schedule(fl, "hourly", hourly, in{ID: "x"}, tc.opt))
			r.idle(r.eng)
			r.advance(tc.jump)
			var got []int
			for _, run := range r.runsOf("sch-mis") {
				got = append(got, run.Tick.Hour())
			}
			if len(got) != len(tc.want) {
				t.Fatalf("fired %v, want %v", got, tc.want)
			}
			seen := map[int]bool{}
			for _, h := range got {
				seen[h] = true
			}
			for _, h := range tc.want {
				if !seen[h] {
					t.Fatalf("fired %v, want %v", got, tc.want)
				}
			}
			// the next fire time is past now: nothing fires again
			r.advance(time.Second)
			if n := len(r.runsOf("sch-mis")); n != len(tc.want) {
				t.Fatalf("%d runs after a second more, want %d", n, len(tc.want))
			}
		})
	}
}

// A paused schedule fires nothing; restarted, its missed ticks follow the
// misfire policy (FireOnce: one run).
func TestSchedulePause(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("sch-pause")
	r.scheduled(r.eng, fl, workflow.Schedule(fl, "beat", everyMinute, in{ID: "x"}))
	r.idle(r.eng)
	if err := r.eng.PauseSchedule(r.ctx, "sch-pause", "beat"); err != nil {
		t.Fatal(err)
	}
	r.advance(3 * time.Minute)
	if n := len(r.runsOf("sch-pause")); n != 0 {
		t.Fatalf("a paused schedule fired %d runs", n)
	}
	if err := r.eng.ResumeSchedule(r.ctx, "sch-pause", "beat"); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	if n := len(r.runsOf("sch-pause")); n != 1 {
		t.Fatalf("a restarted schedule fired %d runs, want 1 for its missed ticks", n)
	}
}

// SkipIfRunning skips a tick while the run of an earlier one lives.
func TestScheduleSkipIfRunning(t *testing.T) {
	r := newFakeRig(t)
	approve := workflow.NewSignal[string]("approve")
	fl := workflow.Define("sch-skip", func(ctx workflow.Ctx, v in) (out, error) {
		_, err := workflow.Wait(ctx, "ok", approve)
		return out{}, err
	}, workflow.Accepts(approve))
	r.scheduled(r.eng, fl, workflow.Schedule(fl, "beat", everyMinute, in{ID: "x"}, workflow.SkipIfRunning()))
	r.idle(r.eng)
	r.advance(time.Minute)
	first := r.runsOf("sch-skip")
	if len(first) != 1 || first[0].Status != journal.RunWaiting {
		t.Fatalf("first tick: %+v", first)
	}
	r.advance(time.Minute)
	if n := len(r.runsOf("sch-skip")); n != 1 {
		t.Fatalf("%d runs while the first still lives", n)
	}
	if err := workflow.Send(r.ctx, r.eng, workflow.RunRef{ID: first[0].ID}, approve, "yes"); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	r.advance(time.Minute)
	if n := len(r.runsOf("sch-skip")); n != 2 {
		t.Fatalf("%d runs after the first ended, want 2", n)
	}
}

// A tick's run is pinned to the flow's current version, never to the build
// that declared the schedule.
func TestScheduleTickPinnedToCurrent(t *testing.T) {
	r := newFakeRig(t)
	v1 := tickFlow("sch-ver", workflow.Version(1))
	v2 := tickFlow("sch-ver", workflow.Version(2))
	w := r.eng.Worker()
	if err := w.Register(v1, v2); err != nil {
		t.Fatal(err)
	}
	if err := w.Schedule(workflow.Schedule(v1, "beat", everyMinute, in{ID: "x"})); err != nil {
		t.Fatal(err)
	}
	r.run(w)
	r.idle(r.eng)
	r.advance(time.Minute)
	if err := versions.SetCurrent(r.ctx, r.eng, "sch-ver", 1, "test"); err != nil {
		t.Fatal(err)
	}
	r.advance(time.Minute)
	runs := r.runsOf("sch-ver")
	if len(runs) != 2 {
		t.Fatalf("%d runs", len(runs))
	}
	pins := map[int]bool{}
	for _, run := range runs {
		pins[run.Pin] = true
	}
	if !pins[1] || !pins[2] {
		t.Fatalf("pins %v, want the newest (2) first, then the current setting (1)", pins)
	}
}

// Code writes a schedule only under a higher revision; an equal revision
// declared otherwise refuses the start; an operator's change keeps the
// revision and survives a restart with the same build.
func TestScheduleRevision(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("sch-rev")
	start := func(s workflow.ScheduleDef) error {
		w := r.eng.Worker()
		if err := w.Register(fl); err != nil {
			t.Fatal(err)
		}
		if err := w.Schedule(s); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(r.ctx)
		cancel() // begin runs before the loop sees the ended ctx
		err := w.Start(ctx)
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	}
	spec := func() string {
		rows, err := r.eng.Schedules(r.ctx)
		if err != nil || len(rows) != 1 {
			t.Fatalf("schedules: %v %v", rows, err)
		}
		return rows[0].Def.Spec.Expr
	}
	if err := start(workflow.Schedule(fl, "s", everyMinute, in{}, workflow.Revision(2))); err != nil {
		t.Fatal(err)
	}
	if err := start(workflow.Schedule(fl, "s", hourly, in{}, workflow.Revision(1))); err != nil || spec() != everyMinute.Expr {
		t.Fatalf("a lower revision: %v, spec %s", err, spec())
	}
	if err := start(workflow.Schedule(fl, "s", hourly, in{}, workflow.Revision(2))); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("an equal revision declared otherwise: %v", err)
	}
	if err := r.eng.PutSchedule(r.ctx, workflow.Schedule(fl, "s", cron.Spec{Expr: "*/5 * * * *"}, in{})); err != nil {
		t.Fatal(err)
	}
	if err := start(workflow.Schedule(fl, "s", everyMinute, in{}, workflow.Revision(2))); err != nil || spec() != "*/5 * * * *" {
		t.Fatalf("restart after an operator's change: %v, spec %s", err, spec())
	}
	if err := start(workflow.Schedule(fl, "s", hourly, in{}, workflow.Revision(3))); err != nil || spec() != hourly.Expr {
		t.Fatalf("a higher revision: %v, spec %s", err, spec())
	}
}

// PutSchedule and Worker.Schedule refuse at once what would go wrong only at the ticks. A
// program may build a ScheduleDef by hand, which workflow.Schedule never saw.
func TestAScheduleThatCannotTickIsRefused(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("sch-put")
	if err := r.eng.Worker().Register(fl); err != nil {
		t.Fatal(err)
	}
	good := workflow.ScheduleDef{Flow: "sch-put", Name: "s", Spec: hourly, Input: []byte(`{"ID":"x"}`)}
	for name, c := range map[string]struct {
		change func(d *workflow.ScheduleDef)
		want   error
	}{
		"no flow":                     {func(d *workflow.ScheduleDef) { d.Flow = "" }, workflow.ErrMisuse},
		"no name":                     {func(d *workflow.ScheduleDef) { d.Name = "" }, workflow.ErrMisuse},
		"a flow with a zero byte":     {func(d *workflow.ScheduleDef) { d.Flow = "sch\x00put" }, workflow.ErrMisuse},
		"a name that is not UTF-8":    {func(d *workflow.ScheduleDef) { d.Name = "s\xff" }, workflow.ErrMisuse},
		"an unknown misfire policy":   {func(d *workflow.ScheduleDef) { d.Misfire = workflow.FireAll + 1 }, workflow.ErrMisuse},
		"a negative misfire policy":   {func(d *workflow.ScheduleDef) { d.Misfire = -1 }, workflow.ErrMisuse},
		"the machine's own zone":      {func(d *workflow.ScheduleDef) { d.Spec.Loc = time.Local }, workflow.ErrMisuse},
		"no expression":               {func(d *workflow.ScheduleDef) { d.Spec.Expr = "" }, workflow.ErrMisuse},
		"30 February":                 {func(d *workflow.ScheduleDef) { d.Spec.Expr = "0 0 30 2 *" }, workflow.ErrMisuse},
		"a window below 0":            {func(d *workflow.ScheduleDef) { d.Window = -time.Hour }, workflow.ErrMisuse},
		"FireAll with SkipIfRunning":  {func(d *workflow.ScheduleDef) { d.Misfire, d.SkipIfRunning = workflow.FireAll, true }, workflow.ErrMisuse},
		"a jitter below 0":            {func(d *workflow.ScheduleDef) { d.Jitter = -time.Second }, workflow.ErrMisuse},
		"an input the body can't use": {func(d *workflow.ScheduleDef) { d.Input = []byte(`{"ID":7}`) }, workflow.ErrDecode},
	} {
		d := good
		c.change(&d)
		if err := r.eng.PutSchedule(r.ctx, d); !errors.Is(err, c.want) {
			t.Errorf("%s: PutSchedule: %v, want %v", name, err, c.want)
		}
		if err := r.eng.Worker().Schedule(d); !errors.Is(err, c.want) {
			t.Errorf("%s: Worker.Schedule: %v, want %v", name, err, c.want)
		}
	}
	if rows, err := r.eng.Schedules(r.ctx); err != nil || len(rows) != 0 {
		t.Errorf("a refused schedule was saved: %+v, %v", rows, err)
	}
	leap, either := good, good
	leap.Name, leap.Spec.Expr = "leap", "0 0 29 2 *"
	either.Name, either.Spec.Expr = "either", "0 0 30 2 1" // 30 February or a Monday
	elsewhere := good
	elsewhere.Flow, elsewhere.Input = "sch-elsewhere", []byte(`7`) // no body here can tell
	for _, d := range []workflow.ScheduleDef{good, leap, either, elsewhere} {
		if err := r.eng.PutSchedule(r.ctx, d); err != nil {
			t.Errorf("schedule %s of %s: %v", d.Name, d.Flow, err)
		}
		if err := r.eng.Worker().Schedule(d); err != nil {
			t.Errorf("Worker.Schedule of %s of %s: %v", d.Name, d.Flow, err)
		}
	}
}

// A flow may be registered after its schedule. Start then refuses an input that the body
// cannot read, and saves no schedule.
func TestStartChecksAScheduleDeclaredBeforeItsFlow(t *testing.T) {
	r := newFakeRig(t)
	w := r.eng.Worker()
	spoiled := workflow.ScheduleDef{Flow: "sch-late", Name: "spoiled", Spec: hourly, Input: []byte(`{"ID":7}`)}
	good := workflow.ScheduleDef{Flow: "sch-late", Name: "good", Spec: hourly, Input: []byte(`{"ID":"x"}`)}
	if err := w.Schedule(good, spoiled); err != nil {
		t.Fatal(err)
	}
	if err := w.Register(tickFlow("sch-late")); err != nil {
		t.Fatal(err)
	}
	if err := w.Start(r.ctx); !errors.Is(err, workflow.ErrDecode) {
		t.Errorf("Start: %v, want ErrDecode", err)
	}
	if rows, err := r.eng.Schedules(r.ctx); err != nil || len(rows) != 0 {
		t.Errorf("a refused start saved %+v, %v", rows, err)
	}
}

// Two triggers of one second are one run, and the second call says so.
func TestTriggerTwiceInASecond(t *testing.T) {
	r := newFakeRig(t, engine.NoScheduler())
	fl := tickFlow("sch-second")
	r.scheduled(r.eng, fl, workflow.Schedule(fl, "beat", hourly, in{ID: "x"}))
	r.idle(r.eng)
	first, err := r.eng.TriggerSchedule(r.ctx, "sch-second", "beat")
	if err != nil {
		t.Fatal(err)
	}
	r.advance(999 * time.Millisecond)
	if again, err := r.eng.TriggerSchedule(r.ctx, "sch-second", "beat"); !errors.Is(err, workflow.ErrExists) || again.ID != first.ID {
		t.Errorf("in the same second: %+v, %v; want ErrExists and the run %s", again, err, first.ID)
	}
	r.advance(time.Millisecond)
	if again, err := r.eng.TriggerSchedule(r.ctx, "sch-second", "beat"); err != nil || again.ID == first.ID {
		t.Errorf("in the next second: %+v, %v; want a new run", again, err)
	}
}

// TriggerSchedule starts a tick now; NoScheduler fires nothing.
func TestScheduleTriggerAndNoScheduler(t *testing.T) {
	r := newFakeRig(t, engine.NoScheduler())
	fl := tickFlow("sch-trig")
	r.scheduled(r.eng, fl, workflow.Schedule(fl, "beat", everyMinute, in{ID: "x"}))
	r.idle(r.eng)
	r.advance(3 * time.Minute)
	if n := len(r.runsOf("sch-trig")); n != 0 {
		t.Fatalf("a NoScheduler worker fired %d runs", n)
	}
	r.advance(10 * time.Second) // between two ticks
	ref, err := r.eng.TriggerSchedule(r.ctx, "sch-trig", "beat")
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	if s := r.status(ref); s != journal.RunDone {
		t.Fatalf("triggered run is %s", s)
	}
	if runs := r.runsOf("sch-trig"); len(runs) != 1 || !runs[0].Tick.Equal(epoch.Add(3*time.Minute+10*time.Second)) {
		t.Fatalf("the triggered runs are %+v, want one whose Tick is the moment of the trigger", runs)
	}
	if _, err := r.eng.TriggerSchedule(r.ctx, "sch-trig", "nope"); !errors.Is(err, workflow.ErrNotFound) {
		t.Fatalf("trigger of an unknown schedule: %v", err)
	}
}

// A SkipIfRunning tick fired again after its Advance failed (a crash between
// the tick's Create and Advance) finds its own run in the slot: Advance
// records that run, and the tick starts nothing more.
func TestRefiredSkipTickKeepsItsRun(t *testing.T) {
	r := newFakeRig(t)
	f := once(fails)
	f.armed.Store(false) // until the worker has started
	r.eng = r.engineOn(&hooked{Backend: r.be, before: f.in("Advance")}, engine.GiveBackDelay(time.Millisecond))
	approve := workflow.NewSignal[string]("approve")
	fl := workflow.Define("sch-refire", func(ctx workflow.Ctx, v in) (out, error) {
		_, err := workflow.Wait(ctx, "ok", approve)
		return out{}, err
	}, workflow.Accepts(approve))
	r.scheduled(r.eng, fl, workflow.Schedule(fl, "beat", everyMinute, in{ID: "x"}, workflow.SkipIfRunning()))
	r.idle(r.eng)
	f.armed.Store(true)
	r.advance(time.Minute)
	r.idle(r.eng)
	if !f.hit.Load() {
		t.Fatal("Advance never failed")
	}
	runs := r.runsOf("sch-refire")
	if len(runs) != 1 {
		t.Fatalf("%d runs, want 1", len(runs))
	}
	rows, err := r.eng.Schedules(r.ctx)
	if err != nil || len(rows) != 1 {
		t.Fatalf("%v, %v", rows, err)
	}
	if rows[0].LastRun != runs[0].ID {
		t.Fatalf("Advance recorded run %q, want the tick's own %q", rows[0].LastRun, runs[0].ID)
	}
}

// Two triggers at one instant of the backend's clock name one tick: the
// second is told the run exists, not handed it as its own.
func TestTriggerTwiceAtOneInstant(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("sch-trig2")
	r.scheduled(r.eng, fl, workflow.Schedule(fl, "beat", hourly, in{ID: "x"}))
	r.idle(r.eng)
	first, err := r.eng.TriggerSchedule(r.ctx, "sch-trig2", "beat")
	if err != nil {
		t.Fatal(err)
	}
	second, err := r.eng.TriggerSchedule(r.ctx, "sch-trig2", "beat")
	if !errors.Is(err, workflow.ErrExists) || second.ID != first.ID {
		t.Fatalf("second trigger: %v, %v; want ErrExists with %v", second, err, first.ID)
	}
}

// A schedule's tick passes the start interceptors, which read the library's
// origin (the schedule made the tick's key); a refusal makes that tick start
// nothing, and the next tick still fires.
func TestScheduleTickPassesInterceptors(t *testing.T) {
	var (
		mu     sync.Mutex
		seen   = map[string]bool{} // tick key: read as the library's
		refuse = true
	)
	ic := func(ctx context.Context, r workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
		if r.Flow != "sch-ic" {
			return next(ctx, r)
		}
		mu.Lock()
		seen[r.Key] = workflow.StartOrigin(ctx).FromLibrary()
		no := refuse
		refuse = false
		mu.Unlock()
		if no {
			return workflow.RunRef{}, errBlocked
		}
		return next(ctx, r)
	}
	r := newFakeRig(t, engine.InterceptStart(ic))
	fl := tickFlow("sch-ic")
	r.scheduled(r.eng, fl, workflow.Schedule(fl, "beat", everyMinute, in{ID: "x"}))
	r.idle(r.eng)
	r.fk.Advance(time.Minute)
	r.idle(r.eng)
	if runs := r.runsOf("sch-ic"); len(runs) != 0 {
		t.Fatalf("a refused tick started %d runs", len(runs))
	}
	r.fk.Advance(time.Minute)
	r.idle(r.eng)
	runs := r.runsOf("sch-ic")
	if len(runs) != 1 {
		t.Fatalf("%d runs after a refused tick and a passed one, want 1", len(runs))
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 2 {
		t.Fatalf("the interceptor saw the ticks %v, want 2", seen)
	}
	for key, lib := range seen {
		if !lib {
			t.Errorf("the tick %q reached the interceptor as a direct start", key)
		}
	}
	if !runs[0].LibraryKey || !strings.HasPrefix(runs[0].Source, "schedule:") {
		t.Fatalf("the tick run was written with library key %v and source %q", runs[0].LibraryKey, runs[0].Source)
	}
	if !strings.Contains(r.log.String(), "refused by a start interceptor") {
		t.Fatalf("the refused tick was not logged: %s", r.log.String())
	}
}
