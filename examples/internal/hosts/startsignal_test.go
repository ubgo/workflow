package hosts_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
)

// A start with a signal whose key names a run that is there (design 4.2, the row
// of WithSignal): no event is dropped while the sender reads success. A failed
// holder keeps the signal; the ended run of a kept key keeps nothing and says so,
// unless it has the delivery already; and one delivery is kept once.
func TestStartWithSignalOnARunThatIsThere(t *testing.T) {
	eachEngine(t, func(t *testing.T, h *engines) {
		var down error
		fl := define("ticket", func(ctx workflow.Ctx, _ string) (string, error) {
			if _, err := workflow.Run(ctx, "open", func(context.Context) (string, error) { return "", down }); err != nil {
				return "", err
			}
			return wait(ctx)
		})
		eng := h.engine(t)
		defer h.work(t, eng, []workflow.Definition{fl})()
		start := func(run, in, delivery string, opts ...workflow.StartOption) (workflow.RunRef, error) {
			hd, err := fl.Start(t.Context(), eng, in, append(opts, workflow.Key(run), workflow.WithSignal(ok, delivery, workflow.DeliveryID(delivery)))...)
			return hd.Ref(), err
		}
		// begin starts a run by its key alone and drives it as far as it goes.
		begin := func(t *testing.T, run string, opts ...workflow.StartOption) workflow.RunRef {
			t.Helper()
			hd, err := fl.Start(t.Context(), eng, "in", append(opts, workflow.Key(run))...)
			if err != nil {
				t.Fatal(err)
			}
			h.settle(t, eng, fl, hd.Ref())
			return hd.Ref()
		}
		// answers starts run again with a signal: want is the error, and kept the
		// deliveries the first run holds after it. The handle names that run, with
		// another input too.
		answers := func(t *testing.T, first workflow.RunRef, run, in, delivery string, want error, kept string, opts ...workflow.StartOption) {
			t.Helper()
			ref, err := start(run, in, delivery, opts...)
			if !errors.Is(err, want) || errors.Is(err, workflow.ErrExists) == (want == workflow.ErrRunEnded) {
				t.Fatalf("%s: %v, want %v", delivery, err, want)
			}
			if ref.ID != first.ID {
				t.Fatalf("%s: the handle names %s, want %s", delivery, ref.ID, first.ID)
			}
			equal(t, "deliveries kept after "+delivery, deliveries(t, eng, first), kept)
		}

		t.Run("a failed holder keeps it", func(t *testing.T) {
			for run, opts := range map[string][]workflow.StartOption{"live-only": nil, "kept": {workflow.KeepKey()}} {
				down = errors.New("the queue is down")
				first := begin(t, run, opts...)
				answers(t, first, run, "in", "evt-1", workflow.ErrExists, "[evt-1]", opts...)
				answers(t, first, run, "in", "evt-1", workflow.ErrExists, "[evt-1]", opts...)
				answers(t, first, run, "other", "evt-2", workflow.ErrKeyConflict, "[evt-1]", opts...)
				info, err := eng.Info(t.Context(), first)
				if err != nil {
					t.Fatal(err)
				}
				equal(t, "status", info.Status, workflow.StatusFailed)
				down = nil
				if err := eng.Reset(t.Context(), first, journal.ResetRequest{From: "open#0"}); err != nil {
					t.Fatal(err)
				}
				e := h.settle(t, eng, fl, first)
				ends(t, e, workflow.StatusDone)
				equal(t, "the reset run takes it", e.out, "evt-1")
			}
		})
		t.Run("the ended run of a kept key keeps nothing", func(t *testing.T) {
			down = nil
			first := begin(t, "ends", workflow.KeepKey())
			answers(t, first, "ends", "in", "evt-1", workflow.ErrExists, "[evt-1]", workflow.KeepKey())
			ends(t, h.settle(t, eng, fl, first), workflow.StatusDone)
			answers(t, first, "ends", "in", "evt-2", workflow.ErrRunEnded, "[evt-1]", workflow.KeepKey())
			answers(t, first, "ends", "in", "evt-1", workflow.ErrExists, "[evt-1]", workflow.KeepKey())
			answers(t, first, "ends", "other", "evt-3", workflow.ErrKeyConflict, "[evt-1]", workflow.KeepKey())

			gone := begin(t, "cancelled", workflow.KeepKey())
			if err := eng.Cancel(t.Context(), gone); err != nil {
				t.Fatal(err)
			}
			answers(t, gone, "cancelled", "in", "evt-4", workflow.ErrRunEnded, "[]", workflow.KeepKey())

			if err := eng.Idle(t.Context()); err != nil { // a clock that jumps past a claim takes its lease
				t.Fatal(err)
			}
			h.clk.Advance(time.Hour)
			if n, err := eng.Prune(t.Context(), h.clk.Now(), 100); err != nil || n == 0 {
				t.Fatalf("pruned %d: %v", n, err)
			}
			for in, want := range map[string]error{"in": workflow.ErrRunEnded, "other": workflow.ErrKeyConflict} {
				if ref, err := start("ends", in, "evt-5", workflow.KeepKey()); !errors.Is(err, want) || ref.ID != first.ID {
					t.Fatalf("a start on a pruned run's kept key: %v %v, want %v and %s", ref, err, want, first.ID)
				}
			}
		})
		t.Run("the key of an ended run that is not kept is free", func(t *testing.T) {
			down = nil
			first := begin(t, "free")
			answers(t, first, "free", "in", "evt-1", workflow.ErrExists, "[evt-1]")
			ends(t, h.settle(t, eng, fl, first), workflow.StatusDone)
			second, err := start("free", "in", "evt-2")
			if err != nil || second.ID == first.ID {
				t.Fatalf("a start after the end: %v %v, want a new run", second, err)
			}
			equal(t, "deliveries of the new run", deliveries(t, eng, second), "[evt-2]")
			equal(t, "the new run takes it", h.settle(t, eng, fl, second).out, "evt-2")
		})
	})
}

// deliveries are the delivery ids of the signals a run keeps, in order, taken
// ones too.
func deliveries(t *testing.T, eng *engine.Engine, ref workflow.RunRef) []string {
	t.Helper()
	v, err := history.Read(t.Context(), eng.Backend(), ref)
	if err != nil {
		t.Fatal(err)
	}
	ids := []string{}
	for _, r := range v.Records {
		if r.DeliveryID != "" {
			ids = append(ids, r.DeliveryID)
		}
	}
	return ids
}
