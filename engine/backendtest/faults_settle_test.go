package backendtest_test

import (
	"context"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// settled is a fault that changes what Settle is given.
func settled(change func(*journal.Settlement)) func(*memory.Backend) on {
	return always(on{settled: change})
}

const callTimeoutCase = "child/call-gives-up-at-its-timeout"

var settleFaults = []fault{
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
	{"a signal has no time", []string{"signal/is-stamped-when-it-is-kept"}, always(on{snapshot: func(s *journal.Snapshot) {
		for i := range s.Records {
			s.Records[i].At = time.Time{}
		}
	}})},
	{"a stale settle says nothing", []string{"claim/stale-lease-writes-nothing"}, always(on{forgives: "Settle"})},
	{"a stale put says nothing", []string{"journal/put-fenced-by-lease", "claim/stale-lease-writes-nothing"}, always(on{forgives: "Put"})},
	{"a give-back's due time is ignored", []string{"settle/give-back-with-a-delay"}, settled(func(s *journal.Settlement) {
		if s.Abandon {
			s.DueAt = time.Time{}
		}
	})},
	{"a signal makes a run given back due", []string{"settle/give-back-with-a-delay"}, settled(func(s *journal.Settlement) {
		if s.Abandon && !s.DueAt.IsZero() {
			s.Abandon, s.Status = false, journal.RunWaiting
		}
	})},
	{"a give-back counts as a lost worker", []string{"settle/give-back-with-a-delay"}, always(on{snapshot: func(s *journal.Snapshot) {
		for i := range s.Records {
			s.Records[i].Reclaims++
		}
	}})},
	{"a wait's deadline is lost", []string{"settle/waits-until-its-time", "settle/keeps-every-field", "settle/a-snooze-ends-at-the-timeout", callTimeoutCase}, settled(func(s *journal.Settlement) {
		if s.Status == journal.RunWaiting && s.Waits != nil {
			s.DueAt = time.Time{}
		}
	})},
	{"a signal makes a job's next try due", []string{"settle/retry-waits-for-its-time"}, settled(func(s *journal.Settlement) {
		if s.Status == journal.RunQueued && s.Continue == nil {
			s.Status = journal.RunWaiting
		}
	})},
	{"a cancel request beats a finished pass", []string{"settle/done-wins-over-a-cancel-request"}, func(b *memory.Backend) on {
		return on{settled: func(s *journal.Settlement) {
			if r, _ := b.Get(context.Background(), workflow.RunRef{ID: s.Run}); r.CancelAsked && s.Status == journal.RunDone {
				s.Status = journal.RunCancelled
			}
		}}
	}},
	{"a run's output is lost", []string{"settle/keeps-every-field"}, row(func(r *backend.RunRow) { r.Output = nil })},
	{"a run's error is lost", []string{"settle/keeps-every-field"}, row(func(r *backend.RunRow) { r.Err = nil })},
	{"a run's progress is lost", []string{"settle/keeps-every-field"}, settled(func(s *journal.Settlement) { s.Progress = nil })},
	{"a row does not say what the run waits for", []string{"settle/keeps-every-field"}, row(func(r *backend.RunRow) { r.Waits = nil })},
	{"a run ends when the engine says it did", []string{"settle/commit-time"}, func(*memory.Backend) on {
		said := map[workflow.RunID]time.Time{}
		return on{settled: func(s *journal.Settlement) { said[s.Run] = s.Now }, row: func(r *backend.RunRow) {
			if !r.Ended.IsZero() {
				r.Ended = said[r.ID]
			}
		}}
	}},
	{"a signal during the pass wakes nobody", []string{"signal/race-sets-the-wake-flag", "child/kept-done-delivers-its-end"}, func(b *memory.Backend) on {
		return on{settle: func(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
			_, err := b.Settle(ctx, l, s)
			if err == nil && s.Status == journal.RunWaiting && status(ctx, b, s.Run) == journal.RunQueued {
				if c, ok := grab(ctx, b, s.Run); ok {
					return b.Settle(ctx, c.Lease, s)
				}
			}
			return nil, err
		}}
	}},
	{"a wait with no deadline is due now", []string{"signal/no-signal-stays-waiting"}, func(b *memory.Backend) on {
		return on{settled: func(s *journal.Settlement) {
			if s.Status == journal.RunWaiting && s.DueAt.IsZero() {
				s.DueAt, _ = b.Now(context.Background())
			}
		}}
	}},
	{"a continue is a plain requeue", []string{"continue/starts-the-next-generation", "continue/late-child-end-is-history", "view/whole-run"},
		settled(func(s *journal.Settlement) { s.Continue = nil })},
	{"a continue gives the slots back", []string{"limits/continue-keeps-slots"}, func(b *memory.Backend) on {
		return on{settle: func(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
			if s.Continue != nil {
				_, _, _ = b.Admit(ctx, backend.Admission{Run: s.Run, Lease: l})
			}
			return b.Settle(ctx, l, s)
		}}
	}},
	{"a cancel request is said to end the run", []string{"cancel/running-is-a-request"}, func(b *memory.Backend) on {
		return on{cancel: func(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
			cs, err := b.Cancel(ctx, id)
			if err == nil && len(cs) == 0 {
				cs = []journal.Change{{Run: id, Was: journal.RunRunning, Status: journal.RunCancelled}}
			}
			return cs, err
		}}
	}},
	{"no cancel is said to end a run", []string{"cancel/idle-runs-end-at-once"}, func(b *memory.Backend) on {
		return on{cancel: func(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
			_, err := b.Cancel(ctx, id)
			return nil, err
		}}
	}},
	{"a running run's cancel is forgotten", []string{"cancel/claim-after-lost-lease-settles-cancelled", "cancel/running-is-a-request"}, func(b *memory.Backend) on {
		return on{cancel: func(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
			if status(ctx, b, id) == journal.RunRunning {
				return nil, nil
			}
			return b.Cancel(ctx, id)
		}}
	}},
}
