package engine_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// twoWaits is version v of "mv": it waits for two signals when its input
// says so, and ends at once otherwise; version 1 under a limit of 1.
func twoWaits(v int, sig workflow.Signal[string]) workflow.Flow[in, out] {
	fl := workflow.Define("mv", func(ctx workflow.Ctx, x in) (out, error) {
		if x.ID == "waits" {
			for _, name := range []string{"one", "two"} {
				if _, err := workflow.Wait(ctx, name, sig); err != nil {
					return out{}, err
				}
			}
		}
		return out{N: v}, nil
	}, workflow.Version(v), workflow.Accepts(sig))
	if v == 1 {
		fl = fl.LimitBy(1, func(in) string { return "mv:k" })
	}
	return fl
}

// A run moved to a version without LimitBy gives back the slot it held
// under the old one at its next claim: a waiter of the key runs while the
// moved run still waits (third blind review, finding 2).
func TestMovedWithoutLimitsGivesBackSlots(t *testing.T) {
	r := newRig(t)
	sig := workflow.NewSignal[string]("go")
	v1, v2 := twoWaits(1, sig), twoWaits(2, sig)
	r.worker(r.eng, defs(v1, v2))
	a := startAll(r, v1, "waits")[0]
	r.eventually("the first run waiting", func() bool { return r.status(a.Ref()) == journal.RunWaiting })
	b := startAll(r, v1, "quick")[0]
	r.idle(r.eng)
	if s := r.status(b.Ref()); s != journal.RunQueued {
		t.Fatalf("the second run is %s while the first holds the key", s)
	}
	if err := r.eng.Move(r.ctx, a.Ref(), 2); err != nil {
		t.Fatal(err)
	}
	if err := workflow.Send(r.ctx, r.eng, a.Ref(), sig, "one"); err != nil {
		t.Fatal(err)
	}
	allDone(r, []workflow.Handle[out]{b})
	if s := r.status(a.Ref()); s != journal.RunWaiting {
		t.Fatalf("the moved run is %s, want waiting for its second signal", s)
	}
}

// A run that waits for a full key still ends cancelled at its whole-run
// timeout: the claim takes it again no later than the timeout's end, and
// the timeout is checked before admission (third blind review, finding 9).
func TestTimeoutWhileWaitingForASlot(t *testing.T) {
	r := newFakeRig(t)
	sig := workflow.NewSignal[string]("go")
	waits := func(ctx workflow.Ctx, x in) (out, error) {
		_, err := workflow.Wait(ctx, "ok", sig)
		return out{N: 1}, err
	}
	key := func(in) string { return "to:k" }
	timed := workflow.Define("to-timed", waits, workflow.Accepts(sig), workflow.Timeout(time.Minute)).
		LimitBy(1, key, workflow.ReleaseWhileWaiting())
	holder := workflow.Define("to-holder", waits, workflow.Accepts(sig)).LimitBy(1, key)
	r.worker(r.eng, defs(timed, holder))
	tr, err := timed.Start(r.ctx, r.eng, in{ID: "t"})
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	if _, err := holder.Start(r.ctx, r.eng, in{ID: "h"}); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	if err := workflow.Send(r.ctx, r.eng, tr.Ref(), sig, "yes"); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	if s := r.status(tr.Ref()); s != journal.RunQueued {
		t.Fatalf("the timed run is %s while the holder has the key, want queued", s)
	}
	for range 3 {
		r.advance(25 * time.Second)
	}
	if s := r.status(tr.Ref()); s != journal.RunCancelled {
		t.Fatalf("past its whole-run timeout the run waiting for a slot is %s, want cancelled", s)
	}
}

// A run refused because HeldOutside fills its key is not claimed again at
// every poll: the claim passes it over until its RecheckAt, then admits it
// once the outside holders are gone (third blind review, finding 1).
func TestHeldOutsideWaitsForRecheck(t *testing.T) {
	r := newFakeRig(t)
	var held atomic.Int32
	var asked atomic.Int32
	held.Store(1)
	outside := func(context.Context, string) (int, error) {
		asked.Add(1)
		return int(held.Load()), nil
	}
	fl := tickFlow("ho").LimitBy(1, func(in) string { return "ho:k" })
	r.worker(r.eng, defs(fl), engine.HeldOutside(outside))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	first := asked.Load()
	if first == 0 || r.status(h.Ref()) != journal.RunQueued {
		t.Fatalf("under an outside holder: asked %d times, run %s; want asked, queued", first, r.status(h.Ref()))
	}
	for range 5 {
		r.advance(time.Second)
	}
	if n := asked.Load(); n != first {
		t.Fatalf("HeldOutside asked %d times in 5 seconds after the refusal, want none before RecheckAt: the worker spins", n-first)
	}
	held.Store(0)
	r.advance(30 * time.Second)
	if s := r.status(h.Ref()); s != journal.RunDone {
		t.Fatalf("after the outside holder left the run is %s, want done", s)
	}
}

type wideIn struct{ ID int }

// An input that the body of the pin cannot decode when the worker computes
// the run's limit keys settles the run changed, as the body's own decode
// would, not failed (third blind review, finding 5; design 4.9, 6.8).
func TestLimitKeysDecodeMismatchIsChanged(t *testing.T) {
	r := newRig(t)
	v1 := workflow.Define("dm", func(ctx workflow.Ctx, x in) (out, error) { return out{N: 1}, nil }, workflow.Version(1))
	v2 := workflow.Define("dm", func(ctx workflow.Ctx, x wideIn) (out, error) { return out{N: 2}, nil },
		workflow.Version(2), workflow.UpgradeFrom(1)).LimitBy(1, func(wideIn) string { return "dm:k" })
	h, err := v1.Start(r.ctx, r.eng, in{ID: "not a number"})
	if err != nil {
		t.Fatal(err)
	}
	r.worker(r.eng, defs(v2))
	r.eventually("the run settled", func() bool { return r.status(h.Ref()).Stopped() })
	if s := r.status(h.Ref()); s != journal.RunChanged {
		t.Fatalf("a run whose input the body of its pin cannot decode for its limit keys is %s, want changed", s)
	}
}
