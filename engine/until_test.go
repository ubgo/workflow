package engine_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// No worker starts a try an hour after the first one (design 4.6): not a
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
