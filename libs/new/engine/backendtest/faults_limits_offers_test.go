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

var limitOfferFaults = []fault{
	{"a waiter keeps the slot it was offered and did not take", []string{"limits/a-free-slot-is-offered-once", "limits/a-run-that-kills-each-worker-lets-others-pass", "limits/a-run-whose-operator-died-comes-back"}, func(b *memory.Backend) on {
		given := map[workflow.RunID]bool{}
		return on{claim: func(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
			cs, ch, err := b.Claim(ctx, r)
			for _, c := range cs {
				if given[c.Row.ID] { // one asked already: the others wait on beside the free slot
					return cs[:0], ch, err
				}
				given[c.Row.ID] = true
			}
			return cs, ch, err
		}}
	}},
	{"a free slot is offered to every waiter", []string{"limits/a-free-slot-is-offered-once", "limits/a-taken-slot-is-offered-to-no-other-flow"}, func(b *memory.Backend) on {
		var full backend.Limit
		var key string
		return on{
			admit: func(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
				ok, cs, err := b.Admit(ctx, a)
				if ok && len(a.Keys) > 0 {
					key, full = a.Keys[0].Key, backend.MaxRuns(a.Keys[0].Max)
				}
				return ok, cs, err
			},
			claim: func(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
				cs, ch, err := b.Claim(ctx, r)
				if len(cs) == 0 || key == "" || b.SetLimit(ctx, key, backend.NoLimit) != nil {
					return cs, ch, err
				}
				more, _, err := b.Claim(ctx, r)
				return append(cs, more...), ch, errors.Join(err, b.SetLimit(ctx, key, full))
			},
		}
	}},
	{"a move that says yes moves nothing", []string{"limits/a-moved-run-leaves-its-offer"}, always(on{move: func(context.Context, workflow.RunID, int) error { return nil }})},
	{"a moved run takes the offer of a waiter of its new version", []string{"limits/a-moved-run-takes-no-offer-of-its-new-version"}, func(b *memory.Backend) on {
		moved := false
		return on{
			move: func(ctx context.Context, id workflow.RunID, version int) error {
				moved = true
				return b.Move(ctx, id, version)
			},
			claim: func(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
				if moved {
					return nil, nil, nil
				}
				return b.Claim(ctx, r)
			},
		}
	}},
	{"a start saves no maximum", []string{"limits/a-start-is-judged-by-its-own-maximum"}, func(b *memory.Backend) on {
		admitted := false
		return on{
			admit: func(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
				admitted = true
				return b.Admit(ctx, a)
			},
			holding: func(ctx context.Context, key string) (int, backend.Limit, error) {
				n, l, err := b.Holding(ctx, key)
				if !admitted {
					l = backend.Limit{}
				}
				return n, l, err
			},
		}
	}},
	{"a start goes by the first maximum of its key", []string{"limits/a-start-is-judged-by-its-own-maximum", "limits/a-start-that-raises-the-maximum-frees-the-others"}, func(b *memory.Backend) on {
		first := map[string]int{}
		return on{create: func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error) {
			for i := range runs {
				runs[i].Limits = slices.Clone(runs[i].Limits)
				for j, k := range runs[i].Limits {
					if _, ok := first[k.Key]; !ok {
						first[k.Key] = k.Max
					}
					runs[i].Limits[j].Max = first[k.Key]
				}
			}
			return b.Create(ctx, runs...)
		}}
	}},
	{"an answer of 0 refuses each later start", []string{"limits/a-start-after-a-maxof-answer"}, func(b *memory.Backend) on {
		var last map[string]backend.Limit
		return on{
			admit: func(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
				last = a.Max
				return b.Admit(ctx, a)
			},
			create: func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error) {
				for _, nr := range runs {
					for _, k := range nr.Limits {
						if k.SkipWhenFull && last[k.Key] == backend.MaxRuns(0) {
							return nil, workflow.ErrSkipped
						}
					}
				}
				return b.Create(ctx, runs...)
			},
		}
	}},
	{"a claim takes a run an operator holds", []string{"limits/a-run-an-operator-holds-is-offered-nothing", "operator/held-run-is-not-claimed"}, func(b *memory.Backend) on {
		h := holds{}
		return on{acquire: h.acquire(b), claim: func(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
			h.giveBack(ctx, b)
			return b.Claim(ctx, r)
		}}
	}},
	{"RecheckAt is ignored", []string{"limits/a-run-that-asks-again-takes-no-offer", "limits/refused-admit-rechecks-at", "limits/outside-holders-wait-for-recheck"}, admission(func(a *backend.Admission) { a.RecheckAt = time.Time{} })},
}
