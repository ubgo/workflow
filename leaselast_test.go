package workflow_test

import (
	"context"
	"errors"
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
