package backendtest_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// admission is a fault that changes what Admit is given.
func admission(change func(*backend.Admission)) func(*memory.Backend) on {
	return always(on{admission: change})
}

// parks is a fault that says of every key whether a parked run lets it go.
func parks(release bool) func(*memory.Backend) on {
	return admission(func(a *backend.Admission) {
		a.Keys = slices.Clone(a.Keys)
		for i := range a.Keys {
			a.Keys[i].ReleaseWhileWaiting = release
		}
	})
}

var limitFaults = []fault{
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
	{"every run is admitted", []string{"limits/who-waits-and-who-holds", "limits/at-most-n-under-concurrent-claims", "limits/refused-admit-waits-for-a-slot"}, always(on{
		admit: func(context.Context, backend.Admission) (bool, []journal.Change, error) { return true, nil, nil }})},
	{"a parked run always gives its slot back", []string{"limits/parked-holder-keeps-its-slot", "limits/default-holds-through-backoff", "limits/a-refused-run-keeps-a-default-limit", "limits/one-write-frees-two-slots"}, parks(true)},
	{"a parked run never gives its slot back", []string{"limits/a-parent-that-gives-way-blocks-no-child", "limits/parked-holder-keeps-its-slot", "limits/backoff-frees-the-slot"}, parks(false)},
	{"a LimitBy maximum is frozen at its first value", []string{"limits/a-cap-says-where-it-came-from"}, func(*memory.Backend) on {
		first := map[string]int{}
		return on{admission: func(a *backend.Admission) {
			a.Keys = slices.Clone(a.Keys)
			for i, k := range a.Keys {
				if _, ok := first[k.Key]; !ok {
					first[k.Key] = k.Max
				}
				a.Keys[i].Max = first[k.Key]
			}
		}}
	}},
	{"a LimitBy maximum replaces every cap", []string{"limits/a-cap-says-where-it-came-from"}, admission(func(a *backend.Admission) {
		caps := map[string]backend.Limit{}
		for _, k := range a.Keys {
			caps[k.Key] = backend.MaxRuns(k.Max)
		}
		for k, l := range a.Max {
			caps[k] = l
		}
		a.Max = caps
	})},
	{"a MaxOf answer is ignored", []string{"limits/maxof-typed-answers", "limits/a-cap-raised-at-admission-frees-the-others"}, admission(func(a *backend.Admission) { a.Max = nil })},
	{"SetLimit writes nothing", []string{"limits/set-limit-frees-the-waiters", "limits/a-cap-says-where-it-came-from", "limits/a-lifted-cap-frees-every-waiter", "create/skip-when-full-reads-the-stored-cap"},
		always(on{nothing: "SetLimit"})},
	{"keys are admitted one by one", []string{"limits/admit-takes-all-or-none"}, func(b *memory.Backend) on {
		return on{admit: func(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
			keys := a.Keys
			for i := range keys {
				a.Keys = keys[:i+1]
				if ok, _, err := b.Admit(ctx, a); !ok || err != nil {
					return ok, nil, err
				}
			}
			a.Keys = keys
			return b.Admit(ctx, a)
		}}
	}},
	{"an admission needs no lease", []string{"limits/admit-under-a-stale-lease"}, func(b *memory.Backend) on {
		return on{admit: func(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
			ok, _, err := b.Admit(ctx, a)
			return ok || leaseLost(err), nil, nil
		}}
	}},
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
	{"a refusal says nothing about the other runs of its key", []string{"limits/a-full-key-hides-no-other-key"}, newRun(func(r *backend.NewRun) { r.Limits = nil })},
	{"a run that snoozed comes back at its old place", []string{"limits/a-snoozing-backlog-takes-turns"}, always(on{settled: func(s *journal.Settlement) {
		if s.Status == journal.RunQueued && !s.DueAt.IsZero() {
			s.DueAt = time.Unix(0, 0).UTC()
		}
	}})},
	{"a run that went on with another input is not claimed", []string{"limits/a-refusal-leaves-a-continued-run-alone"}, func(b *memory.Backend) on {
		return on{claim: func(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
			cs, gone, err := b.Claim(ctx, r)
			return slices.DeleteFunc(cs, func(c backend.Claimed) bool { return c.Row.Generation > 1 }), gone, err
		}}
	}},
	{"a second worker of an engine finds no run", []string{"worker/stops-claiming-and-is-taken-back"}, func(b *memory.Backend) on {
		return on{claim: func(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
			if strings.HasSuffix(r.Node, "/2") {
				return nil, nil, nil
			}
			return b.Claim(ctx, r)
		}}
	}},
	{"the library's own keys are dropped", []string{"limits/reserved-keys-come-from-create"}, newRun(func(r *backend.NewRun) {
		r.Limits = slices.DeleteFunc(slices.Clone(r.Limits), func(k journal.LimitKey) bool { return strings.HasPrefix(k.Key, "~") })
	})},
	{"a move that says yes moves nothing", []string{"limits/a-moved-run-leaves-its-offer"}, always(on{move: func(context.Context, workflow.RunID, int) error { return nil }})},
	{"a moved run still waits for its old key", []string{"limits/moved-run-waits-for-no-old-key"}, func(b *memory.Backend) on {
		return on{move: func(ctx context.Context, id workflow.RunID, version int) error {
			err := b.Move(ctx, id, version)
			if c, ok := grab(ctx, b, id); ok && err == nil {
				_, _, err = b.Admit(ctx, backend.Admission{Run: id, Lease: c.Lease, Keys: []journal.LimitKey{{Key: "a", Max: 1}}})
			}
			return err
		}}
	}},
	{"outside holders are ignored", []string{"limits/outside-holders-wait-for-recheck"}, admission(func(a *backend.Admission) { a.Outside = nil })},
	{"every run is claimed as one without limits", []string{"limits/a-run-that-names-a-key-is-never-claimed-as-free"}, always(on{claimed: func(c *backend.Claimed) { c.NoLimits = true }})},
	{"RecheckAt is ignored", []string{"limits/a-run-that-asks-again-takes-no-offer", "limits/refused-admit-rechecks-at", "limits/outside-holders-wait-for-recheck"}, admission(func(a *backend.Admission) { a.RecheckAt = time.Time{} })},
	{"a refused run is claimed at every poll", []string{"limits/runs-asked-again-let-others-pass", "limits/refused-admit-waits-for-a-slot"}, admission(func(a *backend.Admission) { a.RecheckAt = time.Unix(1, 0) })},
	{"a key a run no longer names is kept", []string{"limits/admit-with-fewer-keys-gives-back"}, func(*memory.Backend) on {
		var mu sync.Mutex
		named := map[workflow.RunID][]journal.LimitKey{}
		return on{admission: func(a *backend.Admission) {
			mu.Lock()
			defer mu.Unlock()
			if len(a.Keys) == 0 {
				a.Keys = named[a.Run]
			}
			named[a.Run] = a.Keys
		}}
	}},
	{"a cancelled run keeps its slot", []string{"limits/a-cancelled-run-holds-nothing"}, func(b *memory.Backend) on {
		held, gone := map[workflow.RunID]string{}, map[string]bool{}
		return on{
			admit: func(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
				if gone[a.Keys[0].Key] {
					return false, nil, nil
				}
				held[a.Run] = a.Keys[0].Key
				return b.Admit(ctx, a)
			},
			cancel: func(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
				gone[held[id]] = true
				return b.Cancel(ctx, id)
			},
		}
	}},
	{"a failed run counts as a holder", []string{"limits/holding-counts-queued-and-running"}, func(b *memory.Backend) on {
		return on{holding: func(ctx context.Context, key string) (int, backend.Limit, error) {
			n, l, err := b.Holding(ctx, key)
			p, _ := b.Query(ctx, backend.RunQuery{Statuses: []workflow.RunStatus{journal.RunFailed}})
			return n + len(p.Runs), l, err
		}}
	}},
}
