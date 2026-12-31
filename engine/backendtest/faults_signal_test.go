package backendtest_test

import (
	"context"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

var signalFaults = []fault{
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
	{"a signal has no time", []string{"signal/is-stamped-when-it-is-kept"}, always(on{snapshot: func(s *journal.Snapshot) {
		for i := range s.Records {
			s.Records[i].At = time.Time{}
		}
	}})},
	{"a signal dated ahead wakes nobody", []string{"signal/one-dated-ahead-wakes-now"}, func(b *memory.Backend) on {
		return on{deliver: func(ctx context.Context, id workflow.RunID, sig journal.Record) ([]journal.Change, error) {
			if now, err := b.Now(ctx); err != nil || sig.At.After(now) {
				return nil, err
			}
			return b.Deliver(ctx, id, sig)
		}}
	}},
	{"an answer to one wait is a signal like any other", []string{"signal/an-answer-counts-for-its-own-wait"}, always(on{signal: func(r *journal.Record) {
		if strings.HasPrefix(r.DeliveryID, "~answer/") {
			r.DeliveryID = ""
		}
	}})},
}
