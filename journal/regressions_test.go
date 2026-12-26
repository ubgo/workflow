package journal_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow/journal"
)

// A Begin that is refused must change nothing (Table: "an error from fn never
// leaves a run half changed").
func TestRegressRefusedBeginKeepsTheCancel(t *testing.T) {
	ctx, now, st := context.Background(), time.Unix(1000, 0), journal.NewMemoryJournal()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	child := func(address string) (journal.Begun, error) {
		return st.Begin(ctx, journal.BeginRequest{Run: "k", Flow: "kid", Version: 1, Now: now, Parent: &journal.Parent{Run: "p", Address: address, Identity: "k"}})
	}
	settle := func(run journal.RunID, l journal.Lease) error {
		return st.Settle(ctx, l, journal.Settlement{Run: run, Status: journal.RunWaiting, Now: now})
	}
	reset := func() {
		b, err := st.Begin(ctx, journal.BeginRequest{Run: "p", Operator: true, Now: now})
		must(err)
		must(st.Reset(ctx, "p", b.Lease, journal.ResetRequest{From: "c#0", Now: now}))
	}
	pass := func() string {
		b, err := st.Begin(ctx, journal.BeginRequest{Run: "p", Flow: "f", Version: 1, Now: now})
		must(err)
		must(st.Put(ctx, "p", b.Lease, journal.Record{Key: "c#0", ID: "c", Kind: journal.KindCall, Status: journal.StatusWaiting, Attempt: b.Attempt}))
		must(settle("p", b.Lease))
		return journal.Address{Instance: b.Instance, Attempt: b.Attempt, Key: "c#0"}.String()
	}
	first := pass()
	kid, err := child(first) // the child runs from here on
	must(err)
	reset() // which asks the running child to stop
	second := pass()
	reset()
	if _, err := child(second); !errors.Is(err, journal.ErrLeaseLost) {
		t.Fatalf("a start for a call that is history: %v", err)
	}
	must(settle("k", kid.Lease))
	v, err := st.View(ctx, "k")
	must(err)
	if v.Status != journal.RunCancelled {
		t.Fatalf("the child was asked to stop and is %s: the refused Begin dropped the request", v.Status)
	}
}
