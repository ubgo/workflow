package contracttest

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// slowSave is a store on a host with leases, whose lease is over just after the save that a
// try runs: the save took longer than the lease had.
type slowSave struct {
	journal.InlineStore
	running, lost bool
}

func (s *slowSave) Put(ctx context.Context, run journal.RunID, l journal.Lease, recs ...journal.Record) error {
	err := s.InlineStore.Put(ctx, run, l, recs...)
	s.running = s.running || err == nil && recs[0].Status == journal.StatusRunning
	return err
}

func (s *slowSave) JudgeLease() bool {
	if s.running && !s.lost {
		s.lost = true
		return false
	}
	return true
}

type countedCharge struct{ made *int }

func (countedCharge) Name() string { return "charge" }
func (countedCharge) Keyed() bool  { return true }
func (a countedCharge) Run(context.Context, int) (string, error) {
	*a.made++
	return "paid", nil
}

// The charge was taken back before it was sent, and the next release asks for another amount.
// The error that stops the run must not tell the operator that the charge was done.
func TestAChargeThatNeverWentOutIsNotCalledDone(t *testing.T) {
	ctx, made, cents := context.Background(), 0, 90
	fl := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", countedCharge{&made}, cents)
	})
	st := &slowSave{InlineStore: journal.NewMemoryJournal()}
	run := func() error {
		_, err := workflow.RunInline(ctx, fl, "o", workflow.Store(st), workflow.RunIDOf("r"))
		return err
	}
	if err := run(); !errors.Is(err, journal.ErrLeaseLost) || !st.lost || made != 0 {
		t.Fatalf("setting: the lease is over before the charge: %v, lost %v, %d charges", err, st.lost, made)
	}
	v, err := st.View(ctx, "r")
	if err != nil || len(v.Records) != 1 || v.Records[0].Status != journal.StatusRetry || !v.Records[0].Definite || v.Records[0].InputFP == "" {
		t.Fatalf("setting: the record went back to a call that sent nothing: %v, %+v", err, v.Records)
	}
	cents = 85
	err = run()
	if !errors.Is(err, workflow.ErrChanged) || made != 0 {
		t.Fatalf("setting: another input stops the run as changed: %v, %d charges", err, made)
	}
	if strings.Contains(err.Error(), "the saved request was done") {
		t.Errorf("nothing was ever sent, and the operator reads: %v", err)
	}
}
