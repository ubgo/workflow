package journal_test

import (
	"context"
	"errors"
	"strings"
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
	var held journal.Lease // the parent's pass
	child := func(address string) (journal.Begun, error) {
		return st.Begin(ctx, journal.BeginRequest{Run: "k", Flow: "kid", Version: 1, Now: now, ParentLease: held, LeaseOver: true, Parent: &journal.Parent{Run: "p", Address: address, Identity: "k"}})
	}
	settle := func(run journal.RunID, l journal.Lease) error {
		_, err := st.Settle(ctx, l, journal.Settlement{Run: run, Status: journal.RunWaiting, Now: now})
		return err
	}
	reset := func() {
		b, err := st.Begin(ctx, journal.BeginRequest{Run: "p", Operator: true, Now: now})
		must(err)
		_, err = st.Reset(ctx, "p", b.Lease, journal.ResetRequest{From: "c#0", Now: now})
		must(err)
	}
	pass := func() string {
		b, err := st.Begin(ctx, journal.BeginRequest{Run: "p", Flow: "f", Version: 1, Now: now})
		must(err)
		must(st.Put(ctx, "p", b.Lease, journal.Record{Key: "c#0", ID: "c", Kind: journal.KindCall, Status: journal.StatusWaiting, Attempt: b.Attempt}))
		held = b.Lease
		return journal.Address{Instance: b.Instance, Attempt: b.Attempt, Key: "c#0"}.String()
	}
	first := pass()
	kid, err := child(first) // the child runs from here on
	must(err)
	must(settle("p", held))
	reset() // which asks the running child to stop
	second := pass()
	must(settle("p", held))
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

// Resume of a plain job is refused whether it failed or changed: it has no
// saved call to continue over (design 4.7; M1 blind review 9, I2).
func TestResumeOfAPlainJobIsRefused(t *testing.T) {
	for _, status := range []journal.RunStatus{journal.RunFailed, journal.RunChanged} {
		t.Run(string(status), func(t *testing.T) {
			ctx, now, st := context.Background(), time.Unix(1000, 0), journal.NewMemoryJournal()
			b, err := st.Begin(ctx, journal.BeginRequest{Run: "j", Flow: "f", Version: 1, Now: now})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := st.Settle(ctx, b.Lease, journal.Settlement{Run: "j", Status: status, Err: &journal.SavedError{Msg: "stopped"}, Now: now}); err != nil {
				t.Fatal(err)
			}
			_, err = st.Begin(ctx, journal.BeginRequest{Run: "j", Flow: "f", Version: 1, Now: now, Resume: true})
			if !errors.Is(err, journal.ErrMisuse) || !strings.Contains(err.Error(), journal.FromBody) {
				t.Fatalf("resume of a %s plain job: %v", status, err)
			}
			if _, again := st.Resume(ctx, "j", now); again == nil || again.Error() != err.Error() { // one rule for both ways in
				t.Fatalf("Store.Resume of a %s plain job: %v, want %v", status, again, err)
			}
		})
	}
}
