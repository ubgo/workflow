package memory_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// afterPut is a store that calls then once the record with the key was saved for the first time.
type afterPut struct {
	journal.InlineStore
	key  string
	then func()
}

func (a *afterPut) Put(ctx context.Context, run workflow.RunID, l journal.Lease, recs ...journal.Record) error {
	err := a.InlineStore.Put(ctx, run, l, recs...)
	for _, r := range recs {
		if r.Key == a.key && a.then != nil {
			then := a.then
			a.then = nil
			then()
		}
	}
	return err
}

// The host's clock is ahead of the store's or behind it. A Wait with SinceReached takes the yes
// that came after the run had reached it, parked there or still at work, and not one from before.
func TestSinceReachedGoesByTheStoresOrder(t *testing.T) {
	ctx := context.Background()
	yes := workflow.NewSignal[string]("yes")
	for name, off := range map[string]time.Duration{"ahead": 2 * time.Second, "the same": 0, "behind": -2 * time.Second} {
		for _, isAtWork := range []bool{false, true} {
			t.Run(name+map[bool]string{false: ", parked", true: ", at work"}[isAtWork], func(t *testing.T) {
				start := time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)
				its, host := clock.NewFake(start), clock.NewFake(start.Add(off))
				st := memory.New(memory.WithClock(its)).Inline()
				send := func(text string) {
					t.Helper()
					if _, err := st.Deliver(ctx, "r", journal.Record{ID: yes.Name(), Output: []byte(`"` + text + `"`)}); err != nil {
						t.Fatal(err)
					}
				}
				fl := workflow.Define("ask", func(ctx workflow.Ctx, _ string) (string, error) {
					_, err := workflow.Run(ctx, "mail", func(context.Context) (string, error) {
						send("old")
						its.Advance(time.Second)
						host.Advance(time.Second)
						return "", nil
					})
					if err != nil {
						return "", err
					}
					return workflow.Wait(ctx, "ok", yes, workflow.SinceReached())
				}, workflow.Accepts(yes))
				later := func() {
					its.Advance(time.Second)
					host.Advance(time.Second)
					send("new")
				}
				over := &afterPut{InlineStore: st, key: "ok#0"}
				if isAtWork {
					over.then = later
				}
				run := func() (string, error) {
					return workflow.RunInline(ctx, fl, "", workflow.Store(over), workflow.Clock(host), workflow.RunIDOf("r"))
				}
				got, err := run()
				if !isAtWork {
					if !errors.Is(err, workflow.ErrWaiting) {
						t.Fatalf("it hears %q, %v, with only the old yes there; want it waiting", got, err)
					}
					later()
				}
				if isAtWork && err == nil {
					if got != "new" {
						t.Errorf("it hears %q, want the new yes", got)
					}
					return
				}
				if got, err = run(); err != nil || got != "new" {
					t.Errorf("it hears %q, %v, want the new yes", got, err)
				}
			})
		}
	}
}
