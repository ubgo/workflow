package contracttest

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// shortGrace is the grace of the passes here, and slowAnswer how long a slow codec takes.
const (
	shortGrace = 200 * time.Millisecond
	slowAnswer = 5 * shortGrace
)

// slowRead is JSON behind a key service: the second read of one saved result, which is the
// first one of a later pass, takes its time.
type slowRead struct {
	key   string
	takes time.Duration
	reads *atomic.Int32
}

func (slowRead) Name() string { return "slow" }

func (slowRead) Marshal(_ context.Context, _ workflow.CodecInfo, v any) ([]byte, error) {
	return json.Marshal(v)
}

func (c slowRead) Unmarshal(ctx context.Context, info workflow.CodecInfo, b []byte, v any) error {
	if info.Key == c.key && info.Payload == journal.PayloadOutput && c.reads.Add(1) == 2 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(c.takes):
		}
	}
	return json.Unmarshal(b, v)
}

// slowReads is how long the codec takes in each case. The first is the setting: it shows that
// the flow does what the test wants of it when nothing is slow.
var slowReads = map[string]time.Duration{"a codec that answers at once": 0, "a codec that answers after the grace": slowAnswer}

func constant(n int) func(context.Context) (int, error) {
	return func(context.Context) (int, error) { return n, nil }
}

// A branch reads its saved results while the body comes to a new call. The code is the same and
// the codec answers in the end, so the run does not stop as changed.
func TestASlowCodecIsNoChangedCode(t *testing.T) {
	sig := workflow.NewSignal[bool]("go-on")
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		side := workflow.Go(ctx, func(ctx workflow.Ctx) (int, error) {
			a, err := workflow.Run(ctx, "first", constant(1))
			if err != nil {
				return 0, err
			}
			b, err := workflow.Run(ctx, "second", constant(2))
			return a + b, err
		})
		if _, err := workflow.Wait(ctx, "wait", sig); err != nil {
			return 0, err
		}
		c, err := workflow.Run(ctx, "new", constant(4))
		if err != nil {
			return 0, err
		}
		ab, err := side.Get(ctx)
		return ab + c, err
	}, workflow.Accepts(sig))
	for name, takes := range slowReads {
		t.Run(name, func(t *testing.T) {
			var reads atomic.Int32
			st := journal.WithCodec(journal.NewMemoryJournal(), slowRead{"first#0", takes, &reads})
			out, err := workflow.RunInline(t.Context(), fl, 0, workflow.Store(st), workflow.RunIDOf("r"), workflow.Grace(shortGrace),
				workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte("true"), nil }))
			if reads.Load() < 2 {
				t.Fatalf("the setting: no later pass read the result, it was read %d times", reads.Load())
			}
			if err != nil || out != 7 {
				t.Errorf("%d, %v; want 7: only the codec was slow", out, err)
			}
		})
	}
}

// besideAWait is a flow whose body waits for a signal with no deadline, beside a branch that
// fails once and is tried again. stuck runs in the branch before its second call, each pass.
func besideAWait(tries *atomic.Int32, stuck func()) workflow.Flow[int, int] {
	sig := workflow.NewSignal[bool]("go-on")
	return workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		side := workflow.Go(ctx, func(ctx workflow.Ctx) (int, error) {
			if _, err := workflow.Run(ctx, "first", constant(1)); err != nil {
				return 0, err
			}
			stuck()
			return workflow.Run(ctx, "second", func(context.Context) (int, error) {
				if tries.Add(1) == 1 {
					return 0, errors.New("the bank is away")
				}
				return 2, nil
			}, workflow.Retry(workflow.RetryPolicy{Attempts: 3, Initial: time.Millisecond}))
		})
		if _, err := workflow.Wait(ctx, "wait", sig); err != nil {
			return 0, err
		}
		return side.Get(ctx)
	}, workflow.Accepts(sig))
}

// The next try of a branch's call is made also when the pass that came for it read the result
// before it slowly: the signal that the body waits for may never come.
func TestASlowCodecForgetsNoRetry(t *testing.T) {
	for name, takes := range slowReads {
		t.Run(name, func(t *testing.T) {
			var reads, tries atomic.Int32
			st := journal.WithCodec(journal.NewMemoryJournal(), slowRead{"first#0", takes, &reads})
			_, err := workflow.RunInline(t.Context(), besideAWait(&tries, func() {}), 0, workflow.Store(st), workflow.RunIDOf("r"), workflow.Grace(shortGrace))
			if !errors.Is(err, workflow.ErrWaiting) || reads.Load() < 2 {
				t.Fatalf("the setting: %v after %d reads, want a run that waits for its signal after a second pass", err, reads.Load())
			}
			if tries.Load() != 2 {
				t.Errorf("the call was tried %d times, want 2", tries.Load())
			}
		})
	}
}

// A pass leaves a branch behind that computes for too long before a call between two tries. The
// run says what it waits for and comes back for the try, though no signal came.
func TestABranchLeftBehindForgetsNoRetry(t *testing.T) {
	var passes, tries atomic.Int32
	over := make(chan struct{})
	defer close(over)
	fl := besideAWait(&tries, func() {
		if passes.Add(1) == 2 {
			<-over
		}
	})
	st, clk := journal.NewMemoryJournal(), clock.NewFake(startOf2026)
	_, err := workflow.RunInline(t.Context(), fl, 0, workflow.Store(st), workflow.RunIDOf("r"), workflow.Clock(clk), workflow.Grace(shortGrace))
	if !errors.Is(err, workflow.ErrWaiting) || passes.Load() != 3 {
		t.Fatalf("%v after %d passes, want a run that waits for its signal after 3", err, passes.Load())
	}
	if tries.Load() != 2 {
		t.Errorf("the call was tried %d times, want 2", tries.Load())
	}
	if took := clk.Now().Sub(startOf2026); took < time.Minute || took > 2*time.Minute {
		t.Errorf("the run came back after %v, want about a minute", took)
	}
	v, err := st.View(t.Context(), "r")
	if err != nil || len(v.Waits) != 1 || v.Waits[0].Signal != "go-on" || !v.DueAt.IsZero() {
		t.Errorf("the run waits for %+v, due %v, %v; want its signal alone", v.Waits, v.DueAt, err)
	}
}

// A branch that is blocked on the body through plain Go is blocked again in each pass. The run is
// due again all the same, for nobody can tell it from a slow one, after pauses that grow up to an
// hour. RunInline does not wait for that.
func TestARunWithABlockedBranchComesBackEverMoreSeldom(t *testing.T) {
	sig := workflow.NewSignal[int]("go-on")
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		got := make(chan int, 1)
		side := workflow.Go(ctx, func(ctx workflow.Ctx) (int, error) { return workflow.Run(ctx, "use", constant(<-got)) })
		n, err := workflow.Wait(ctx, "wait", sig)
		if err != nil {
			return 0, err
		}
		got <- n
		return side.Get(ctx)
	}, workflow.Accepts(sig))
	st, clk := journal.NewMemoryJournal(), clock.NewFake(startOf2026)
	opts := []workflow.InlineOption{workflow.Clock(clk), workflow.Grace(shortGrace)}
	if _, err := workflow.RunInline(t.Context(), fl, 0, opts...); !errors.Is(err, workflow.ErrWaiting) {
		t.Errorf("a run without a store: %v, want ErrWaiting", err)
	}
	opts = append(opts, workflow.Store(st), workflow.RunIDOf("r"))
	for _, c := range []struct{ since, pause time.Duration }{{0, time.Minute}, {10 * time.Minute, 10 * time.Minute}, {5 * time.Hour, time.Hour}} {
		clk.Set(startOf2026.Add(c.since))
		if _, err := workflow.RunInline(t.Context(), fl, 0, opts...); !errors.Is(err, workflow.ErrWaiting) {
			t.Fatalf("after %v: %v, want ErrWaiting", c.since, err)
		}
		v, err := st.View(t.Context(), "r")
		if err != nil || !v.DueAt.Equal(clk.Now().Add(c.pause)) || len(v.Waits) != 1 {
			t.Errorf("after %v the run is due at %v for %+v, %v; want %v from now and its signal alone", c.since, v.DueAt, v.Waits, err, c.pause)
		}
	}
	if _, err := st.Deliver(t.Context(), "r", journal.Record{ID: "go-on", Output: []byte("7")}); err != nil {
		t.Fatal(err)
	}
	if out, err := workflow.RunInline(t.Context(), fl, 0, opts...); err != nil || out != 7 {
		t.Errorf("once the signal came: %d, %v, want 7", out, err)
	}
}
