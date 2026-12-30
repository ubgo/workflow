package engine_test

import (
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

// Retention prunes final runs older than it from the worker loop, every few
// minutes on the engine's clock (design 6.4); with no Retention nothing is
// pruned.
func TestRetentionPrunes(t *testing.T) {
	for _, keep := range []bool{false, true} {
		var opts []engine.Option
		if keep {
			opts = append(opts, engine.Retention(time.Hour))
		}
		r := newFakeRig(t, opts...)
		var n atomic.Int32
		fl := plain("kept", &n)
		r.worker(r.eng, defs(fl))
		h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
		if err != nil {
			t.Fatal(err)
		}
		r.idle(r.eng)
		r.advance(30 * time.Minute)
		if _, err := r.eng.Get(r.ctx, h.Ref()); err != nil {
			t.Fatalf("retention %v: a run younger than the retention is gone: %v", keep, err)
		}
		for range 9 { // 45 more minutes, a housekeeping round every five
			r.advance(5 * time.Minute)
		}
		_, err = r.eng.Get(r.ctx, h.Ref())
		if keep && err == nil {
			t.Fatal("a run older than the retention was not pruned")
		}
		if !keep && err != nil {
			t.Fatalf("no retention, yet the run is gone: %v", err)
		}
	}
}

// noPrune hides the memory backend's Pruner.
type noPrune struct{ backend.Backend }

// A worker refuses to start with a retention its backend cannot prune.
func TestRetentionNeedsPrune(t *testing.T) {
	r := newFakeRig(t)
	eng := engine.New(noPrune{memory.New(memory.WithClock(r.fk))}, engine.Clock(r.fk), engine.Retention(time.Hour))
	var n atomic.Int32
	w := eng.Worker()
	if err := w.Register(plain("p", &n)); err != nil {
		t.Fatal(err)
	}
	if err := w.Start(r.ctx); !errors.Is(err, workflow.ErrUnsupported) {
		t.Fatalf("start with retention and no Pruner: %v, want ErrUnsupported", err)
	}
}

// A due run that no live worker serves is reported while the worker runs,
// not only at its start: once when it crosses UnservedAfter, once when it
// clears (design 4.9 point 5).
func TestUnservedReportedWhileRunning(t *testing.T) {
	r := newFakeRig(t)
	var n atomic.Int32
	r.worker(r.eng, defs(plain("served", &n)), engine.UnservedAfter(time.Minute))
	h, err := plain("ghost", &n).Start(r.ctx, r.eng, in{ID: "g"})
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	const msg = "unserved runs: due and no live worker serves their version"
	if strings.Contains(r.log.String(), msg) {
		t.Fatal("reported before it waited UnservedAfter")
	}
	r.advance(5 * time.Minute)
	if c := strings.Count(r.log.String(), msg); c != 1 {
		t.Fatalf("unserved reports after the first round: %d, want 1\n%s", c, r.log.String())
	}
	r.advance(5 * time.Minute)
	if c := strings.Count(r.log.String(), msg); c != 1 {
		t.Fatalf("unserved reports after the second round: %d, want 1 (once on crossing)", c)
	}
	if err := r.eng.Cancel(r.ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	r.advance(5 * time.Minute)
	if !strings.Contains(r.log.String(), "unserved runs cleared") {
		t.Fatalf("no report when the unserved runs cleared\n%s", r.log.String())
	}
}

// The line about unserved runs counts those that wait for a worker, at the
// start of a worker and on its round: a failed run waits for a person.
func TestUnservedLineLeavesOutFailedRuns(t *testing.T) {
	r := newFakeRig(t)
	ghost := workflow.Define("ghost", func(workflow.Ctx, in) (out, error) { return out{}, nil })
	for range 3 {
		if _, err := ghost.Start(r.ctx, r.eng, in{ID: "g"}); err != nil {
			t.Fatal(err)
		}
	}
	cs, _, err := r.be.Claim(r.ctx, backend.ClaimRequest{Node: "n", Max: 1, Lease: time.Minute, LiveWithin: time.Second, Holds: []string{"codec:json"},
		Flows: map[string]backend.ServedFlow{"ghost": {Versions: []backend.ServedVersion{{Version: 1}}}}})
	if err != nil || len(cs) != 1 {
		t.Fatalf("claimed %d: %v", len(cs), err)
	}
	if _, err := r.be.Settle(r.ctx, cs[0].Lease, journal.Settlement{Run: cs[0].Row.ID, Status: journal.RunFailed}); err != nil {
		t.Fatal(err)
	}
	r.fk.Advance(10 * time.Minute)
	r.worker(r.eng, defs(plain("served", new(atomic.Int32))))
	r.idle(r.eng)
	r.advance(5 * time.Minute)
	lines := 0
	for _, l := range strings.Split(r.log.String(), "\n") {
		if !strings.Contains(l, "unserved runs: due") {
			continue
		}
		lines++
		if !strings.Contains(l, `"runs":2,`) || !strings.Contains(l, `"metric":"workflow.runs.unserved"`) {
			t.Errorf("the line is %s, want 2 runs and the metric's name", l)
		}
	}
	if lines != 2 {
		t.Errorf("%d lines, want one at the start and one on the round\n%s", lines, r.log.String())
	}
}
