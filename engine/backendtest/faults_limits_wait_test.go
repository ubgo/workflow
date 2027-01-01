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

var limitWaitFaults = []fault{
	{"every run is claimed as one without limits", []string{"limits/a-run-that-names-a-key-is-never-claimed-as-free"}, always(on{claimed: func(c *backend.Claimed) { c.NoLimits = true }})},
	{"outside holders are ignored", []string{"limits/outside-holders-wait-for-recheck"}, admission(func(a *backend.Admission) { a.Outside = nil })},
	{"a run once admitted is let in for good", []string{"limits/run-stopped-by-its-child-wins-its-slot-again", "limits/resumed-run-wins-its-slot-again"}, func(b *memory.Backend) on {
		in := map[workflow.RunID]bool{}
		return on{admit: func(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
			if in[a.Run] {
				return true, nil, nil
			}
			ok, _, err := b.Admit(ctx, a)
			in[a.Run] = ok
			return ok, nil, err
		}}
	}},
	{"a parked run always gives its slot back", []string{"limits/parked-holder-keeps-its-slot", "limits/default-holds-through-backoff", "limits/a-refused-run-keeps-a-default-limit", "limits/one-write-frees-two-slots"}, parks(true)},
	{"a waiter refused on its second key keeps the others waiting", []string{"limits/refused-on-another-key-hides-no-waiter", "limits/a-refusal-leaves-other-waits-alone"}, func(b *memory.Backend) on {
		refused := map[workflow.RunID]int{}
		return on{
			admit: func(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
				ok, cs, err := b.Admit(ctx, a)
				if !ok {
					refused[a.Run]++
				}
				return ok, cs, err
			},
			claim: func(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
				for _, n := range refused {
					if n > 1 {
						return nil, nil, nil
					}
				}
				return b.Claim(ctx, r)
			},
		}
	}},
	{"a refused run keeps its slots whoever holds the full key", []string{"limits/runs-that-wait-for-each-other-all-end", "limits/random-keys-all-end",
		"limits/a-woken-run-meets-one-that-wants-its-key", "limits/two-running-flows-swap-keys"}, func(b *memory.Backend) on {
		holds, kept := map[workflow.RunID][]string{}, map[workflow.RunID][]string{} // what a run was last admitted under; what a refused one still has
		return on{admit: func(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
			delete(kept, a.Run)
			a.Outside = map[string]int{}
			for _, keys := range kept {
				for _, k := range keys {
					a.Outside[k]++
				}
			}
			ok, cs, err := b.Admit(ctx, a)
			names := make([]string, len(a.Keys))
			for i, k := range a.Keys {
				names[i] = k.Key
			}
			if ok {
				holds[a.Run] = names
			} else if err == nil {
				for _, k := range holds[a.Run] {
					if slices.Contains(names, k) {
						kept[a.Run] = append(kept[a.Run], k)
					}
				}
			}
			return ok, cs, err
		}}
	}},
	{"a refusal says nothing about the other runs of its key", []string{"limits/a-full-key-hides-no-other-key"}, newRun(func(r *backend.NewRun) { r.Limits = nil })},
	{"a run that snoozed comes back at its old place", []string{"limits/a-snoozing-backlog-takes-turns"}, always(on{settled: func(s *journal.Settlement) {
		if s.Status == journal.RunQueued && !s.DueAt.IsZero() {
			s.DueAt = time.Unix(0, 0).UTC()
		}
	}})},
	{"Move writes nothing", []string{"limits/a-refusal-leaves-a-moved-run-alone", "move/pins-a-live-run", "limits/moved-run-waits-for-no-old-key"}, always(on{
		move: func(context.Context, workflow.RunID, int) error { return nil }})},
	{"a run that went on with another input is not claimed", []string{"limits/a-refusal-leaves-a-continued-run-alone"}, func(b *memory.Backend) on {
		return on{claim: func(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
			cs, gone, err := b.Claim(ctx, r)
			return slices.DeleteFunc(cs, func(c backend.Claimed) bool { return c.Row.Generation > 1 }), gone, err
		}}
	}},
	{"a refused run is claimed at every poll", []string{"limits/runs-asked-again-let-others-pass", "limits/refused-admit-waits-for-a-slot"}, admission(func(a *backend.Admission) { a.RecheckAt = time.Unix(1, 0) })},
	{"the runs beside a refused one wait until its timeout", []string{"limits/a-refusal-puts-off-no-timeout"}, func(b *memory.Backend) on {
		return on{admit: func(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
			v, err := b.View(ctx, a.Run)
			if err != nil {
				return false, nil, err
			}
			a.RecheckAt, a.Timeout = a.AskAgainAt(v.TimeoutFrom), 0
			return b.Admit(ctx, a)
		}}
	}},
}
