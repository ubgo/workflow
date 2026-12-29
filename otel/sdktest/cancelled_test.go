package sdktest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
	wfotel "github.com/ubgo/workflow/otel"
)

// engineNamesTheStoredStatus says whether the engine's notices name the status
// the store wrote for a run that was cancelled while a pass ran it.
//
// FLIP IT TO true once the engine does: every case below then wants exactly
// one cancelled end and no other. Then delete the paragraph "A run cancelled
// while a pass runs it" in otel/doc.go, and this constant with its false
// branch.
const engineNamesTheStoredStatus = false

// A run cancelled while a pass runs it always ends cancelled in the store.
// What the counters see of it, as doc.go states: want is today's end notices
// by status, wrong because the pass names the status it asked for, or none.
func TestRunCancelledDuringItsPass(t *testing.T) {
	const lease = 30 * time.Second
	for name, c := range map[string]struct {
		after func(ctx workflow.Ctx) error // what the body does once the cancel was asked
		want  map[string]int64             // today: runs.ended by status
		shows string                       // today: the status the pass's end shows, "" for none
		how   string                       // "stop": the worker is stopped; "dead": it died with the lease
	}{
		"the pass parks": {
			after: func(ctx workflow.Ctx) error { return workflow.Sleep(ctx, "nap", time.Hour) },
			want:  map[string]int64{}, shows: "waiting",
		},
		"the pass fails": {
			after: func(workflow.Ctx) error { return errors.New("down") },
			want:  map[string]int64{"failed": 1}, shows: "failed",
		},
		"the pass is given back":  {want: map[string]int64{}, how: "stop"},
		"the worker died with it": {want: map[string]int64{}, how: "dead"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			fk := clock.NewFake(t0)
			be := memory.New(memory.WithClock(fk))
			r := newRig(t, wfotel.WithClock(fk))
			eng := engine.New(be, engine.Clock(fk), engine.Poll(5*time.Millisecond), engine.Lease(lease),
				engine.Observe(r.inst.Observer()), engine.Hook(r.inst.Hooks()))
			entered, asked := make(chan struct{}), make(chan struct{})
			fl := workflow.Define("mid", func(ctx workflow.Ctx, in item) (item, error) {
				if _, err := workflow.Run(ctx, "work", func(ctx context.Context) (item, error) {
					close(entered)
					select {
					case <-asked:
						return in, nil
					case <-ctx.Done():
						return in, ctx.Err()
					}
				}); err != nil {
					return in, err
				}
				return in, c.after(ctx)
			})
			h, err := fl.Start(ctx, eng, item{1})
			if err != nil {
				t.Fatal(err)
			}
			w := eng.Worker()
			if err := w.Register(fl); err != nil {
				t.Fatal(err)
			}
			wctx, stop := context.WithCancel(ctx)
			defer stop()
			done := make(chan error, 1)
			start := func() { go func() { done <- w.Start(wctx) }() }
			if c.how == "dead" { // a claim whose worker is never heard of again
				cs, err := be.Claim(ctx, engine.ClaimRequest{Node: "dead", Max: 1, Lease: lease, Holds: []string{"codec:json"},
					Flows: map[string]engine.ServedFlow{"mid": {Versions: []engine.ServedVersion{{Version: 1}}}}})
				if err != nil || len(cs) != 1 {
					t.Fatalf("claimed %d runs, %v", len(cs), err)
				}
			} else {
				start()
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal("the pass never ran its call")
				}
			}
			if err := eng.Cancel(ctx, h.Ref()); err != nil {
				t.Fatal(err)
			}
			switch c.how {
			case "stop":
				stop()
			case "dead":
				fk.Advance(lease + time.Second)
				start()
			default:
				close(asked) // before a renewal tells the pass of the cancel
			}
			for {
				row, err := eng.Get(ctx, h.Ref())
				if err != nil {
					t.Fatal(err)
				}
				if row.Status == workflow.StatusCancelled {
					break
				}
				time.Sleep(2 * time.Millisecond)
			}
			stop()
			if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}

			want := c.want
			if engineNamesTheStoredStatus {
				want = map[string]int64{"cancelled": 1}
			}
			for _, s := range []string{"done", "failed", "changed", "cancelled"} {
				if n := r.endsOf("mid", s); n != want[s] {
					t.Errorf("ends counted %s: %d, want %d", s, n, want[s])
				}
			}
			spans := r.named("workflow.flow mid")
			if c.how == "dead" {
				if len(spans) != 0 {
					t.Errorf("a run no pass ended has spans %v", spans)
				}
				return
			}
			if len(spans) != 1 {
				t.Fatalf("spans %v", r.ended())
			}
			shows := c.shows
			if engineNamesTheStoredStatus {
				shows = "cancelled"
			}
			if v, _ := attr(spans[0], wfotel.AttrRunStatus); v.AsString() != shows {
				t.Errorf("the pass's span shows %q, want %q", v.AsString(), shows)
			}
		})
	}
}
