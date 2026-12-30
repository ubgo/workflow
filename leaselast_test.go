package workflow_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// judged is the journal of a host whose lease ran out while the pass prepared.
type judged struct {
	*journal.MemoryJournal
	judge func() bool
	calls []string
}

func (j *judged) JudgeLease() bool {
	j.calls = append(j.calls, "lease")
	return j.judge()
}

func (j *judged) Snapshot(ctx context.Context, run journal.RunID) (journal.Snapshot, error) {
	j.calls = append(j.calls, "snapshot")
	return j.MemoryJournal.Snapshot(ctx, run)
}

// The pass asks its host about the lease once, after everything it reads and
// last before the body. A lease that is over, or a host that panics there, begins
// no body.
func TestTheLeaseIsJudgedLastBeforeTheBody(t *testing.T) {
	over := errors.New("the lease is over")
	for _, c := range []struct {
		name  string
		judge func(stop context.CancelCauseFunc) bool
		began bool
	}{
		{"held", func(context.CancelCauseFunc) bool { return true }, true},
		{"over", func(stop context.CancelCauseFunc) bool { stop(over); return false }, false},
		{"a panic", func(context.CancelCauseFunc) bool { panic("no clock") }, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, stop := context.WithCancelCause(bg)
			defer stop(nil)
			st := &judged{MemoryJournal: journal.NewMemoryJournal(), judge: func() bool { return c.judge(stop) }}
			bodies := 0
			fl := workflow.Define("judged", func(workflow.Ctx, int) (int, error) { bodies++; return 1, nil })
			b, err := st.Begin(bg, journal.BeginRequest{Run: "r", Flow: "judged", Version: 1, Input: []byte("0"), KeyHash: "sha256"})
			if err != nil {
				t.Fatal(err)
			}
			b.Count = 1 // as a run that saved something: the pass reads its history
			res := fl.Pass(ctx, journal.PassRequest{Run: "r", Lease: b.Lease, Journal: st, Begun: b})
			if res.Began != c.began || (bodies == 1) != c.began || (res.End == journal.PassLost) == c.began {
				t.Errorf("began %v, %d bodies, the pass ended %s (%v); want a body: %v", res.Began, bodies, res.End, res.Err, c.began)
			}
			if len(st.calls) != 2 || st.calls[0] != "snapshot" || st.calls[1] != "lease" {
				t.Errorf("the pass asked %v, want the snapshot, then the lease", st.calls)
			}
		})
	}
}

// askedLease is the journal of a host that answers the questions about its lease in
// order, and yes after the last.
type askedLease struct {
	*journal.MemoryJournal
	held  []func() bool
	saved []journal.Status
}

func (j *askedLease) JudgeLease() bool {
	if len(j.held) == 0 {
		return true
	}
	f := j.held[0]
	j.held = j.held[1:]
	return f()
}

func (j *askedLease) Put(ctx context.Context, run journal.RunID, l journal.Lease, recs ...journal.Record) error {
	for _, r := range recs {
		j.saved = append(j.saved, r.Status)
	}
	return j.MemoryJournal.Put(ctx, run, l, recs...)
}

// After the save that an action runs, the host is asked once, and that one answer
// decides: a no, or a panic of the host, runs no action, though the host would say
// yes a moment later. Only a no takes the save back: once host code panicked, the
// pass saves nothing more.
func TestTheLeaseIsAskedOnceAfterTheSave(t *testing.T) {
	yes, no := func() bool { return true }, func() bool { return false }
	for _, c := range []struct {
		name  string
		last  func() bool
		saved []journal.Status
	}{
		{"over", no, []journal.Status{journal.StatusRunning, journal.StatusRetry}},
		{"a panic", func() bool { panic("no clock") }, []journal.Status{journal.StatusRunning}},
	} {
		t.Run(c.name, func(t *testing.T) {
			st := &askedLease{MemoryJournal: journal.NewMemoryJournal(), held: []func() bool{yes, yes, c.last}} // before the body, before the save, after it
			ran := 0
			fl := workflow.Define("asked", func(ctx workflow.Ctx, _ int) (int, error) {
				return workflow.Run(ctx, "charge", func(context.Context) (int, error) { ran++; return 1, nil })
			})
			b, err := st.Begin(bg, journal.BeginRequest{Run: "r", Flow: "asked", Version: 1, Input: []byte("0"), KeyHash: "sha256"})
			if err != nil {
				t.Fatal(err)
			}
			res := fl.Pass(bg, journal.PassRequest{Run: "r", Lease: b.Lease, Journal: st, Begun: b})
			if ran != 0 || res.End != journal.PassLost || !slices.Equal(st.saved, c.saved) {
				t.Errorf("the action ran %d times, the pass ended %s (%v), and it saved %v; want 0, lost and %v", ran, res.End, res.Err, st.saved, c.saved)
			}
		})
	}
}
