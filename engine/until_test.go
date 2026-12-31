package engine_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// With an Until of an hour no worker starts a try an hour after the first one: not a
// planned retry, not a snooze, and not a try that a stopped worker cut off.
func TestNoWorkerStartsATryPastUntil(t *testing.T) {
	policy := workflow.RetryPolicy{Attempts: 9, Initial: 10 * time.Minute, Until: time.Hour}
	for _, job := range []bool{false, true} {
		for _, end := range []struct {
			name, says string
			reply      error // nil: the worker stops while the try runs
		}{
			{"retry", "the connection broke", errors.New("the connection broke")},
			{"snooze", "snooze ended past its policy's Until", workflow.Snooze(10 * time.Minute)},
			{"cut off", "nobody knows whether it acted", nil},
		} {
			for _, at := range []struct {
				name  string
				after time.Duration
				tries int // after the restart
			}{{"before", time.Hour - time.Second, 1}, {"at", time.Hour, 0}, {"after", 72 * time.Hour, 0}} {
				t.Run(map[bool]string{false: "call ", true: "job "}[job]+end.name+" "+at.name, func(t *testing.T) {
					r := newFakeRig(t)
					keys := make(chan string, 9)
					began := make(chan struct{}, 9)
					var working atomic.Bool
					try := func(ctx context.Context) (string, error) {
						key, _ := workflow.CallKey(ctx)
						keys <- key
						began <- struct{}{}
						if working.Load() {
							return "paid", nil
						}
						if end.reply == nil {
							<-ctx.Done()
							return "", ctx.Err()
						}
						return "", end.reply
					}
					fl := workflow.Define("late", func(ctx workflow.Ctx, _ string) (string, error) { return try(ctx) }, workflow.JobRetry(policy))
					if !job {
						fl = workflow.Define("late", func(ctx workflow.Ctx, _ string) (string, error) {
							return workflow.Run(ctx, "pay", try)
						}, workflow.Retry(policy))
					}
					h, err := fl.Start(r.ctx, r.eng, "42")
					if err != nil {
						t.Fatal(err)
					}
					stop := r.stoppable(r.worker0(r.eng, fl))
					recv(t, began, "the first try")
					if end.reply != nil {
						r.idle(r.eng) // its end is saved
					}
					stop()
					for len(keys) > 0 { // a worker that stops may take the run it gave back once more
						<-keys
					}
					working.Store(true)
					r.fk.Advance(at.after)
					defer r.stoppable(r.worker0(r.eng, fl))()
					out, err := h.Result(r.ctx)
					if len(keys) != at.tries {
						t.Fatalf("%d tries, want %d (%q %v)", len(keys), at.tries, out, err)
					}
					if at.tries == 1 {
						if out != "paid" || err != nil {
							t.Fatal(out, err)
						}
						return
					}
					if err == nil || !strings.Contains(err.Error(), end.says) || workflow.IsPermanent(err) {
						t.Fatal(out, err)
					}
					from := map[bool]string{false: "pay#0", true: journal.FromBody}[job]
					if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: from}); err != nil {
						t.Fatal(err)
					}
					if out, err := h.Result(r.ctx); out != "paid" || err != nil || len(keys) != 1 {
						t.Fatalf("after the reset: %q %v, %d tries", out, err, len(keys))
					}
				})
			}
		}
	}
}

// A job that waits for a limit slot longer than its Until was never tried, so
// it is not late: it runs when the slot is free, and its hour counts from then,
// so a failed try gets its retry.
func TestAWaitForASlotIsNoLateTry(t *testing.T) {
	r := newFakeRig(t, engine.Lease(100*time.Hour)) // a keeps the slot over the jump
	free, began := make(chan struct{}), make(chan string, 3)
	var tries toldCount
	fl := workflow.Define("slot", func(_ workflow.Ctx, in string) (string, error) {
		began <- in
		if in == "a" {
			hold(t, free)
		} else if tries.Add(1) == 1 {
			return "", errors.New("busy")
		}
		return "ok " + in, nil
	}, workflow.JobRetry(workflow.RetryPolicy{Attempts: 3, Initial: time.Second, Until: time.Hour})).LimitBy(1, func(string) string { return "slot:k" })
	a, err := fl.Start(r.ctx, r.eng, "a")
	if err != nil {
		t.Fatal(err)
	}
	r.worker(r.eng, defs(fl), engine.Slots(4))
	recv(t, began, "a")
	b, err := fl.Start(r.ctx, r.eng, "b")
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("b claimed and refused", func() bool {
		row, err := r.eng.Get(r.ctx, b.Ref())
		return err == nil && row.FullKey != "" && row.Status == journal.RunQueued
	})
	r.fk.Advance(66 * time.Minute)
	close(free)
	recv(t, began, "b")
	r.eventually("b's second try", func() bool { // each round lets it come due
		r.fk.Advance(time.Second)
		return tries.Load() >= 2
	})
	for h, want := range map[workflow.Handle[string]]string{a: "ok a", b: "ok b"} {
		if out, err := h.Result(r.ctx); out != want || err != nil {
			t.Errorf("%q %v, want %q", out, err, want)
		}
	}
}
