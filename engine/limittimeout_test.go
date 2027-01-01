package engine_test

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// TestARefusalBesideItPutsOffNoTimeout: a run waits for a full key, and its timeout of
// one minute passes. A younger run of the same flow, made in the last second of that
// minute, is claimed first and refused. The older one is ended at its own minute, not
// at that of the younger one.
func TestARefusalBesideItPutsOffNoTimeout(t *testing.T) {
	r := newFakeRig(t)
	sig := workflow.NewSignal[string]("go")
	key := func(in) string { return "acct:7" }
	holder := workflow.Define("holder", func(ctx workflow.Ctx, _ in) (out, error) {
		_, err := workflow.Wait(ctx, "ok", sig)
		return out{}, err
	}, workflow.Accepts(sig)).LimitBy(1, key)
	timed := tickFlow("timed", workflow.Timeout(time.Minute)).LimitBy(1, key)
	began, letGo := make(chan struct{}), make(chan struct{})
	busy := workflow.Define("busy", func(ctx workflow.Ctx, _ in) (out, error) {
		return workflow.Run(ctx, "work", func(ctx context.Context) (out, error) {
			close(began)
			select {
			case <-letGo:
				return out{N: 1}, nil
			case <-ctx.Done():
				return out{}, ctx.Err()
			}
		})
	})
	r.worker(r.eng, defs(holder, timed, busy), engine.Slots(1))

	h := startAll(r, holder, "h")[0]
	r.idle(r.eng)
	older := startAll(r, timed, "older")[0] // its minute begins
	r.idle(r.eng)
	if s, o := r.status(h.Ref()), r.status(older.Ref()); s != journal.RunWaiting || o != journal.RunQueued {
		t.Fatalf("the holder is %s and the run behind it %s, want waiting and queued", s, o)
	}
	r.advance(58 * time.Second)

	// The one slot of the worker is in use while the younger run comes and the minute ends.
	startAll(r, busy, "b")
	select {
	case <-began:
	case <-r.ctx.Done():
		t.Fatal("the busy run did not begin")
	}
	r.fk.Advance(time.Second)
	younger := startAll(r, timed, "younger")[0]
	r.fk.Advance(2 * time.Second) // 61 seconds: the older one is over its timeout
	close(letGo)
	r.idle(r.eng)

	if s := r.status(younger.Ref()); s != journal.RunQueued {
		t.Fatalf("the younger run is %s, want queued: the key is full and its minute is not over", s)
	}
	if s := r.status(older.Ref()); s != journal.RunCancelled {
		t.Fatalf("one second past its timeout the older run is %s, want cancelled", s)
	}
}
