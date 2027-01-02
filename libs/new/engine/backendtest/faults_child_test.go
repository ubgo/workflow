package backendtest_test

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// childEndsWake delivers a child's end as a signal like any other.
func childEndsWake(b *memory.Backend) on {
	return on{settle: func(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
		r, _ := b.Get(ctx, workflow.RunRef{ID: s.Run})
		_, err := b.Settle(ctx, l, s)
		if err == nil && r.Parent != nil && s.Status.Ended() {
			_, _ = b.Deliver(ctx, r.Parent.Run, journal.Record{ID: "~child", Output: []byte(`{}`)})
		}
		return nil, err
	}}
}

const callTimeoutCase = "child/call-gives-up-at-its-timeout"

var childFaults = []fault{
	{"a child's end reaches no parent", []string{"child/end-wakes-its-parent", "prune/never-a-child-a-live-run-points-at"},
		newRun(func(r *backend.NewRun) { r.Parent = nil })},
	{"no cancel reaches the children", []string{"child/cancelled-with-its-parent"}, newRun(func(r *backend.NewRun) {
		if r.Parent != nil {
			r.Parent.Detached = true
		}
	})},
	{"a detached child is cancelled too", []string{"child/cancelled-with-its-parent"}, newRun(func(r *backend.NewRun) {
		if r.Parent != nil {
			r.Parent.Detached = false
		}
	})},
	{"a child's end wakes whatever its parent waits for", []string{"child/end-to-an-old-attempt-is-history", "continue/late-child-end-is-history"}, childEndsWake},
	{"a late end of a child is thrown away", []string{"child/end-to-an-old-attempt-is-history", "continue/late-child-end-is-history"},
		eachStretch(func(_ *journal.View, s *journal.Stretch) {
			s.Records = slices.DeleteFunc(slices.Clone(s.Records), func(r journal.Record) bool { return r.Kind == journal.KindSignal })
		})},
	{"a refused child asks for a version", []string{"child/version-is-that-of-a-new-child"}, func(b *memory.Backend) on {
		return on{create: func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error) {
			if nr := runs[0]; nr.Refused != nil && nr.Version == 0 {
				nr.ID, nr.Key, nr.Refused, nr.Parent = "r_asks", "asks", nil, nil
				if _, err := b.Create(ctx, nr); err != nil { // no version: what a start that needs one is told
					return nil, err
				}
			}
			return b.Create(ctx, runs...)
		}}
	}},
	{"a refused child is started", []string{"child/refused-start-is-a-failed-end"}, newRun(func(nr *backend.NewRun) { nr.Refused = nil })},
	{"a refused child is not a definite no", []string{"child/refused-start-is-a-failed-end"}, newRun(func(nr *backend.NewRun) {
		if nr.Refused != nil {
			nr.Refused = &journal.SavedError{Msg: "refused"}
		}
	})},
	{"a refusal ends a child that runs", []string{"child/refusal-of-a-started-child-is-ignored"}, func(b *memory.Backend) on {
		return on{create: func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error) {
			if r, err := b.Get(ctx, workflow.RunRef{Flow: runs[0].Flow, Key: runs[0].Key}); err == nil && runs[0].Refused != nil {
				_, _ = b.Cancel(ctx, r.ID)
			}
			return b.Create(ctx, runs...)
		}}
	}},
	{"a stopping child is said to be started", []string{"child/still-stopping-wakes-the-parent-to-ask-again"}, always(on{created: func(c *backend.Created) { c.Stopping = false }})},
	{"a pruned child sends its parent nothing", []string{"child/run-is-gone-is-a-failed-end"}, func(b *memory.Backend) on {
		return on{create: func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error) {
			r, err := b.Get(ctx, workflow.RunRef{Flow: runs[0].Flow, Key: runs[0].Key})
			if err == nil && runs[0].Parent != nil && r.Instance == "" { // the right answer, and no more
				return []backend.Created{{ID: r.ID, Existing: true, Unstarted: true, Pruned: true, Status: r.Status}}, nil
			}
			return b.Create(ctx, runs...)
		}}
	}},
	{"a late start makes a child", []string{"child/late-start-changes-nothing"}, func(b *memory.Backend) on {
		return on{create: func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error) {
			cs, err := b.Create(ctx, runs...)
			if errors.Is(err, journal.ErrLeaseLost) {
				runs[0].Parent = nil
				_, _ = b.Create(ctx, runs...) // the error is said all the same
			}
			return cs, err
		}}
	}},
	{"a child with a dead worker is waited for", []string{"child/dead-workers-attempt-is-over"}, func(b *memory.Backend) on {
		return on{create: func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error) {
			if r, err := b.Get(ctx, workflow.RunRef{Flow: runs[0].Flow, Key: runs[0].Key}); err == nil && runs[0].Parent != nil && r.Status == journal.RunRunning {
				return []backend.Created{{ID: r.ID, Existing: true, Status: r.Status, Stopping: true}}, nil
			}
			return b.Create(ctx, runs...)
		}}
	}},
	{"a child started again keeps its old version", []string{"child/version-is-that-of-a-new-child"}, func(b *memory.Backend) on {
		return on{create: func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error) {
			if r, err := b.Get(ctx, workflow.RunRef{Flow: runs[0].Flow, Key: runs[0].Key}); err == nil && runs[0].Version == 0 {
				runs[0].Version = r.Pin
			}
			return b.Create(ctx, runs...)
		}}
	}},
	{"a child's queue is lost", []string{"child/goes-to-the-queue-of-its-flow"}, newRun(func(r *backend.NewRun) {
		if r.Parent != nil {
			r.Queue = ""
		}
	})},
	{"a Call's Timeout is not kept", []string{callTimeoutCase}, func(b *memory.Backend) on {
		return on{put: func(ctx context.Context, id workflow.RunID, l journal.Lease, recs []journal.Record) error {
			recs = slices.Clone(recs)
			for i := range recs {
				if recs[i].Kind == journal.KindCall {
					recs[i].WakeAt = time.Time{}
				}
			}
			return b.Put(ctx, id, l, recs...)
		}}
	}},
	{"a waiting child is not cancelled", []string{callTimeoutCase}, func(b *memory.Backend) on {
		return on{cancel: func(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
			if r, err := b.Get(ctx, workflow.RunRef{ID: id}); err == nil && r.Parent != nil && r.Status == journal.RunWaiting {
				return nil, nil
			}
			return b.Cancel(ctx, id)
		}}
	}},
	{"a start again forgets the signals it lost", []string{"child/lost-signals-fail-the-call"}, newRun(func(nr *backend.NewRun) { nr.DropSignals = true })},
}
