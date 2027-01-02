package backendtest_test

import (
	"context"
	"errors"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

const everyRun = "changes/a-write-answers-every-run-it-changed"

// eachChange is a fault that alters each change.
func eachChange(change func(*journal.Change)) func(*memory.Backend) on {
	return changes(func(cs []journal.Change) []journal.Change {
		for i := range cs {
			change(&cs[i])
		}
		return cs
	})
}

// childResumedAlone stops the parent again after its child's resume.
func childResumedAlone(b *memory.Backend) on {
	return on{resume: func(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
		r, _ := b.Get(ctx, workflow.RunRef{ID: id})
		if _, err := b.Resume(ctx, id); err != nil || r.Parent == nil {
			return nil, err
		}
		if c, ok := grab(ctx, b, r.Parent.Run); ok {
			return b.Settle(ctx, c.Lease, journal.Settlement{Run: r.Parent.Run, Status: journal.RunChanged})
		}
		return nil, nil
	}}
}

// childStopsAll stops a waiting parent for a changed child it does not wait on.
func childStopsAll(b *memory.Backend) on {
	return on{settle: func(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
		r, _ := b.Get(ctx, workflow.RunRef{ID: s.Run})
		_, err := b.Settle(ctx, l, s)
		if err != nil || r.Parent == nil || s.Status != journal.RunChanged || status(ctx, b, r.Parent.Run) != journal.RunWaiting {
			return nil, err
		}
		_, _ = b.Deliver(ctx, r.Parent.Run, journal.Record{ID: "~mark", Output: []byte(`{}`)})
		if c, ok := grab(ctx, b, r.Parent.Run); ok {
			return b.Settle(ctx, c.Lease, journal.Settlement{Run: r.Parent.Run, Status: journal.RunChanged})
		}
		return nil, nil
	}}
}

var changeFaults = []fault{
	{"a write answers its own run only", []string{everyRun}, changes(func(cs []journal.Change) []journal.Change { return cs[:min(1, len(cs))] })},
	{"a write answers nothing", []string{everyRun, "changes/a-continue-names-both-generations"}, changes(func([]journal.Change) []journal.Change { return nil })},
	{"a change is told twice", []string{everyRun}, changes(func(cs []journal.Change) []journal.Change { return append(cs, cs...) })},
	{"a change does not say what the run was", []string{everyRun}, eachChange(func(c *journal.Change) { c.Was = "" })},
	{"a cancelled run is told as waiting", []string{everyRun}, eachChange(func(c *journal.Change) {
		if c.Status == journal.RunCancelled {
			c.Status = journal.RunWaiting
		}
	})},
	{"a continue names the new generation only", []string{"changes/a-continue-names-both-generations"}, eachChange(func(c *journal.Change) {
		if c.Next != "" {
			c.Instance = c.Next
		}
	})},
	{"a refused write says it changed the run", []string{"changes/a-refused-write-answers-none"}, func(b *memory.Backend) on {
		return on{settle: func(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
			cs, err := b.Settle(ctx, l, s)
			if errors.Is(err, journal.ErrLeaseLost) {
				cs = []journal.Change{{Run: s.Run, Was: journal.RunRunning, Status: s.Status}}
			}
			return cs, err
		}}
	}},
	{"a changed child has failed", []string{"changed/child-stops-the-parent-waiting-on-it"}, always(on{settled: func(s *journal.Settlement) {
		if s.Status == journal.RunChanged {
			s.Status = journal.RunFailed
		}
	}})},
	{"a changed run does not say which child stopped it", []string{"changed/child-stops-the-parent-waiting-on-it"}, row(func(r *backend.RunRow) { r.ChangedBy = "" })},
	{"a changed child's resume leaves its parent changed", []string{"changed/acts-on-the-child-wake-the-parent"}, childResumedAlone},
	{"a changed child stops every parent", []string{"changed/parent-not-waiting-on-it-goes-on"}, childStopsAll},
}
