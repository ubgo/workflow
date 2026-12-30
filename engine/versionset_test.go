package engine_test

import (
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/versions"
	"github.com/ubgo/workflow/journal"
)

// The version new runs are pinned to is only set to one a live worker
// serves, unless forced, and only from the setting the operator read.
func TestVersionSettingIsGuarded(t *testing.T) {
	r := newRig(t)
	fl := tickFlow("vs-a")
	r.worker(r.eng, defs(fl))
	r.idle(r.eng)
	admin := r.engine() // another process: it knows the bodies from the fleet only
	if err := versions.SetCurrent(r.ctx, admin, "vs-a", 22, "op"); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("a version nobody serves: %v, want ErrMisuse", err)
	}
	if err := versions.Ramp(r.ctx, admin, "vs-a", 22, 10, "op"); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("a ramp to a version nobody serves: %v, want ErrMisuse", err)
	}
	read, err := versions.Read(r.ctx, admin.Backend(), "vs-a")
	if err != nil {
		t.Fatal(err)
	}
	if err := versions.SetCurrent(r.ctx, admin, "vs-a", fl.Version(), "op", versions.Reason("canary"), versions.Expect(read.Rev)); err != nil {
		t.Fatal(err)
	}
	if err := versions.SetCurrent(r.ctx, admin, "vs-a", fl.Version(), "other", versions.Expect(read.Rev)); !errors.Is(err, journal.ErrLeaseLost) {
		t.Errorf("a change from a stale read: %v, want ErrLeaseLost", err)
	}
	if err := versions.SetCurrent(r.ctx, admin, "vs-a", 22, "op", versions.Force()); err != nil {
		t.Errorf("forced: %v", err)
	}
	got, err := versions.Read(r.ctx, admin.Backend(), "vs-a")
	if err != nil || got.Current != 22 || got.Mode != "set" {
		t.Fatalf("%+v, %v", got, err)
	}
	reasons := 0
	for _, l := range got.Log {
		if l.Reason == "canary" && l.By == "op" {
			reasons++
		}
	}
	if reasons != 1 {
		t.Errorf("the log does not keep the reason: %+v", got.Log)
	}
}

// ManualVersions: the row a worker creates has its first current version and
// stays there when a newer worker comes.
func TestManualVersionsHoldsTheVersion(t *testing.T) {
	r := newRig(t)
	v := func(n int) workflow.Definition {
		return workflow.Define("vs-m", func(ctx workflow.Ctx, i in) (out, error) { return out{N: n}, nil }, workflow.Version(n))
	}
	w := r.worker(r.eng, defs(v(1)), engine.ManualVersions())
	r.idle(r.eng)
	_ = w.Drain(r.ctx)
	r.worker(r.eng, defs(v(2)), engine.ManualVersions(), engine.LiveWithin(time.Millisecond))
	r.idle(r.eng)
	got, err := versions.Read(r.ctx, r.eng.Backend(), "vs-m")
	if err != nil || got.Mode != "set" || got.Current != 1 {
		t.Fatalf("%+v, %v; want manual mode at version 1", got, err)
	}
}

// A schedule made at run time by a process with no worker fires; one flow
// and name declared twice by a worker is refused; a trigger starts now,
// whatever the schedule's jitter.
func TestScheduleOperations(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("vs-s")
	r.scheduled(r.eng, fl)
	r.idle(r.eng)
	if err := r.eng.PutSchedule(r.ctx, workflow.Schedule(fl, "report-17", hourly, in{ID: "17"}, workflow.Jitter(50*time.Minute))); err != nil {
		t.Fatalf("a schedule made at run time: %v", err)
	}
	if _, err := r.eng.TriggerSchedule(r.ctx, "vs-s", "report-17"); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	if runs := r.runsOf("vs-s"); len(runs) != 1 || runs[0].Status != journal.RunDone {
		t.Fatalf("after a trigger: %+v, want one run done now", runs)
	}
	r.advance(time.Hour)
	r.advance(time.Hour)
	if n := len(r.runsOf("vs-s")); n < 2 {
		t.Errorf("%d runs after two hours: the schedule never fired", n)
	}
	d := workflow.Schedule(fl, "twice", hourly, in{ID: "x"})
	if err := r.engine().Worker().Schedule(d, d); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("one schedule declared twice: %v, want ErrMisuse", err)
	}
}

// A deploy that raises the revision keeps the tick it missed.
func TestRevisionKeepsTheMissedTick(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("vs-r")
	w := r.scheduled(r.eng, fl, workflow.Schedule(fl, "nightly", hourly, in{ID: "1"}))
	r.idle(r.eng)
	_ = w.Drain(r.ctx)
	r.fk.Advance(90 * time.Minute)
	r.eng = r.engine()
	r.scheduled(r.eng, fl, workflow.Schedule(fl, "nightly", hourly, in{ID: "2"}, workflow.Revision(2)))
	r.idle(r.eng)
	if n := len(r.runsOf("vs-r")); n != 1 {
		t.Errorf("%d runs, want the one tick the deploy missed", n)
	}
}
