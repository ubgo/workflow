package engine_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

const (
	lackedLine  = "runs are due that this worker cannot open"
	clearedLine = "no run waits for this key any more"
	partialLine = "the check for runs without a key did not look at every run"
	failedLine  = "the check for runs without a key failed"
)

// keyed is a codec that has the key h2, which it hashes with, and h1 when old.
func keyed(old bool) journal.Codec {
	return keeps{hashes{codec.JSON()}, func(need string) bool { return old && need == "hash:h1" }, new(atomic.Int32)}
}

// under makes a due run under the hash key h1.
func (r *rig) under(flow string, id workflow.RunID) {
	r.t.Helper()
	if _, err := r.be.Create(r.ctx, backend.NewRun{ID: id, Flow: flow, Instance: string(id), Input: []byte(`{"ID":"in-the-input"}`),
		InputFP: "sha256:x", Codec: "json", KeyHash: "hmac-sha256/h1", Version: 1}); err != nil {
		r.t.Fatal(err)
	}
	r.idle(r.eng) // the worker has begun its rounds
}

// logged checks how often the log has a line.
func (r *rig) logged(when, line string, want int) {
	r.t.Helper()
	if n := strings.Count(r.log.String(), line); n != want {
		r.t.Fatalf("%s the log says %q %d times, want %d\n%s", when, line, n, want, r.log.String())
	}
}

// Due runs under a key no worker has are told once they are due longer than
// UnservedAfter: once for a flow and a key, however many they are, and again only
// after that was over and came back. The line has no input. An operator can ask.
func TestRunsUnderAKeyNobodyHasAreTold(t *testing.T) {
	r := newFakeRig(t)
	r.eng = r.engineOn(r.be, engine.Codec(keyed(false)))
	var n atomic.Int32
	r.worker(r.eng, defs(plain("held", &n)), engine.UnservedAfter(6*time.Minute))
	r.under("held", "a")
	r.under("held", "b")
	r.under("elsewhere", "x") // of a flow this worker does not serve
	r.advance(5 * time.Minute)
	r.logged("before UnservedAfter", lackedLine, 0)
	r.advance(5 * time.Minute)
	r.logged("after it", lackedLine, 1)
	for _, l := range strings.Split(r.log.String(), "\n") {
		if !strings.Contains(l, lackedLine) {
			continue
		}
		for _, part := range []string{`"level":"WARN"`, `"flow":"held"`, `"need":"hash:h1"`, `"run":"a"`, `"oldest_due":`} {
			if !strings.Contains(l, part) {
				t.Errorf("the line lacks %s: %s", part, l)
			}
		}
	}
	r.logged("after it", "in-the-input", 0)
	got, err := r.eng.Lacked(r.ctx, 6*time.Minute)
	if runs := got.Runs; err != nil || got.Partial || len(runs) != 2 || runs[0].Flow != "elsewhere" || runs[1].Flow != "held" || runs[1].Need != "hash:h1" || runs[1].Run != "a" {
		t.Errorf("Lacked: %+v, %v; want the key h1 for both flows", got, err)
	}
	if got, err := r.eng.Lacked(r.ctx, time.Hour); err != nil || len(got.Runs) != 0 {
		t.Errorf("Lacked for an hour: %+v, %v; want none", got, err)
	}
	r.advance(5 * time.Minute)
	r.logged("a round later", lackedLine, 1)
	r.logged("a round later", clearedLine, 0)

	for _, id := range []workflow.RunID{"a", "b"} {
		if err := r.eng.Cancel(r.ctx, workflow.RunRef{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	r.advance(5 * time.Minute)
	r.logged("with both runs cancelled", clearedLine, 1)
	r.under("held", "c")
	r.advance(5 * time.Minute)
	r.logged("with a new run, before UnservedAfter", lackedLine, 1)
	r.advance(5 * time.Minute)
	r.logged("with a new run, after it", lackedLine, 2)
	if n.Load() != 0 {
		t.Errorf("%d runs ran without their key", n.Load())
	}
}

// A run that is due long says nothing about keys to a worker that has its key: it
// is late for another reason. Here the backend hands out nothing.
func TestAWorkerThatHasTheKeyTellsNothing(t *testing.T) {
	r := newFakeRig(t)
	var asked atomic.Int32
	r.eng = r.engineOn(&hooked{
		Backend: r.be,
		before: func(_ context.Context, method string) error {
			if method == "Lacked" {
				asked.Add(1)
			}
			return nil
		},
		claim: func(context.Context, backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
			return nil, nil, nil
		},
	}, engine.Codec(keyed(true)))
	r.worker(r.eng, defs(plain("held", new(atomic.Int32))), engine.UnservedAfter(time.Minute))
	r.under("held", "a")
	r.advance(5 * time.Minute)
	r.advance(5 * time.Minute)
	r.logged("with the key", lackedLine, 0)
	if asked.Load() != 2 {
		t.Errorf("the worker looked %d times in two rounds, want 2", asked.Load())
	}
}

// A backend that cannot list such runs is not asked, and nothing fails: the worker
// runs its flows. Only an operator who asks is refused.
func TestLackedOnABackendWithoutIt(t *testing.T) {
	r := newFakeRig(t)
	var asked, n atomic.Int32
	r.eng = r.engineOn(&hooked{
		Backend: r.be,
		has:     func(c backend.Capability) bool { return c != backend.CapNeeds && r.be.Has(c) },
		before: func(_ context.Context, method string) error {
			if method == "Lacked" {
				asked.Add(1)
			}
			return nil
		},
	}, engine.Codec(keyed(false)))
	fl := plain("held", &n)
	r.worker(r.eng, defs(fl), engine.UnservedAfter(time.Minute))
	r.under("held", "a")
	r.advance(5 * time.Minute)
	r.logged("without the ability", lackedLine, 0)
	r.logged("without the ability", failedLine, 0)
	if _, err := r.eng.Lacked(r.ctx, time.Minute); !errors.Is(err, workflow.ErrUnsupported) {
		t.Errorf("Lacked: %v, want ErrUnsupported", err)
	}
	if asked.Load() != 0 {
		t.Errorf("the backend was asked %d times", asked.Load())
	}
	if _, err := fl.Start(r.ctx, r.eng, in{ID: "b"}); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	if n.Load() != 1 {
		t.Errorf("%d runs ran, want the one whose key the worker has", n.Load())
	}
}

// A look that fails is logged, and the next rounds go on. It neither tells nor
// takes back anything.
func TestLackedCheckFails(t *testing.T) {
	r := newFakeRig(t)
	var broken atomic.Bool
	r.eng = r.engineOn(&hooked{Backend: r.be, before: func(_ context.Context, method string) error {
		if method == "Lacked" && broken.Load() {
			return errors.New("the database is away")
		}
		return nil
	}}, engine.Codec(keyed(false)))
	r.worker(r.eng, defs(plain("held", new(atomic.Int32))), engine.UnservedAfter(time.Minute))
	r.under("held", "a")
	broken.Store(true)
	r.advance(5 * time.Minute)
	r.logged("while the look fails", failedLine, 1)
	r.logged("while the look fails", lackedLine, 0)
	broken.Store(false)
	r.advance(5 * time.Minute)
	r.logged("once it works", lackedLine, 1)
	broken.Store(true)
	r.advance(5 * time.Minute)
	broken.Store(false)
	r.advance(5 * time.Minute)
	r.logged("after another failure", failedLine, 2)
	r.logged("after another failure", lackedLine, 1)
	r.logged("after another failure", clearedLine, 0)
}

// A partial answer tells what it found, and nothing as over: a run it does not
// name may be where it did not look. That it was partial is said once, until a full
// answer, which also ends what is over.
func TestAPartialLookEndsNothing(t *testing.T) {
	r := newFakeRig(t)
	var answer atomic.Pointer[backend.LackedPage]
	r.eng = r.engineOn(&hooked{Backend: r.be, lacked: func(context.Context, backend.LackedQuery) (backend.LackedPage, error) {
		return *answer.Load(), nil
	}}, engine.Codec(keyed(false)))
	one, two := backend.LackedRuns{Flow: "held", Need: "hash:h1", Run: "a"}, backend.LackedRuns{Flow: "held", Need: "hash:h0", Run: "b"}
	answer.Store(&backend.LackedPage{Runs: []backend.LackedRuns{one}})
	r.worker(r.eng, defs(plain("held", new(atomic.Int32))))
	r.idle(r.eng)
	for _, step := range []struct {
		when                 string
		page                 backend.LackedPage
		told, partial, ended int // how often the log says each, from the start
	}{
		{"after a full answer", backend.LackedPage{Runs: []backend.LackedRuns{one}}, 1, 0, 0},
		{"after a partial one without it", backend.LackedPage{Partial: true}, 1, 1, 0},
		{"after a partial one with another", backend.LackedPage{Runs: []backend.LackedRuns{two}, Partial: true}, 2, 1, 0},
		{"after a full one with both", backend.LackedPage{Runs: []backend.LackedRuns{two, one}}, 2, 1, 0},
		{"after a partial one again", backend.LackedPage{Partial: true}, 2, 2, 0},
		{"after a full one with none", backend.LackedPage{}, 2, 2, 2},
	} {
		answer.Store(&step.page)
		r.advance(5 * time.Minute)
		r.logged(step.when, lackedLine, step.told)
		r.logged(step.when, partialLine, step.partial)
		r.logged(step.when, clearedLine, step.ended)
	}
}
