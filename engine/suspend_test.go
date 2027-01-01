package engine_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
)

// suspendable is the clock of a machine whose running clock stands still while it is
// suspended: after that the wall time is further on, the monotonic reading is not. Its
// timers are real.
type suspendable struct {
	clock.Real
	slept atomic.Int64 // seconds
}

// Now takes the seconds to the wall field itself, since Time.Add moves both readings
// (package time: a flag, 33 bits of seconds, 30 bits of nanoseconds).
func (c *suspendable) Now() time.Time {
	t := time.Now()
	*(*uint64)(unsafe.Pointer(&t)) += uint64(c.slept.Load()) << 30
	return t
}

// TestAPassSeesALeaseThatRanOutInASuspend: the machine is suspended for an hour in the
// first action of a pass. Its lease is over in the store, and another worker may have the
// run, so the pass calls no second action. It did until its next renewal, which the
// running clock put seconds later. The next pass makes the call.
func TestAPassSeesALeaseThatRanOutInASuspend(t *testing.T) {
	const asleep = time.Hour
	clk := &suspendable{}
	before := time.Now()
	clk.slept.Store(int64(asleep / time.Second))
	after := clk.Now()
	if mono, wall := after.Sub(before), after.Round(0).Sub(before.Round(0)); mono > time.Minute || wall < asleep {
		t.Fatalf("setting: the running clock went on by %s and the wall clock by %s", mono, wall)
	}
	clk.slept.Store(0)

	r := newRig(t)
	eng := r.engine(engine.Clock(clk), engine.Lease(3*time.Second)) // the store's own clock goes on as it should
	var passes, paid atomic.Int32
	var paidIn atomic.Int32 // the pass that paid
	fl := workflow.Define("suspend", func(ctx workflow.Ctx, _ in) (out, error) {
		passes.Add(1)
		if _, err := workflow.Run(ctx, "pack", func(context.Context) (out, error) {
			clk.slept.Store(int64(asleep / time.Second))
			return out{}, nil
		}); err != nil {
			return out{}, err
		}
		return workflow.Run(ctx, "pay", func(context.Context) (out, error) {
			paidIn.Store(passes.Load())
			return out{N: int(paid.Add(1))}, nil
		})
	})
	r.worker(eng, defs(fl))
	h, err := fl.Start(r.ctx, eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := h.Result(r.ctx); err != nil || got.N != 1 {
		t.Fatalf("result %+v, %v; want one payment", got, err)
	}
	if n := paidIn.Load(); n != 2 {
		t.Errorf("pass %d paid, want the second: the first had lost its lease", n)
	}
}
