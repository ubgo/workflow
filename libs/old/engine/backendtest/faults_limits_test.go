package backendtest_test

import (
	"context"
	"slices"
	"strings"
	"sync"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

var limitFaults = []fault{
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
	{"the library's own keys are dropped", []string{"limits/reserved-keys-come-from-create"}, newRun(func(r *backend.NewRun) {
		r.Limits = slices.DeleteFunc(slices.Clone(r.Limits), func(k journal.LimitKey) bool { return strings.HasPrefix(k.Key, "~") })
	})},
	{"a moved run still waits for its old key", []string{"limits/moved-run-waits-for-no-old-key"}, func(b *memory.Backend) on {
		return on{move: func(ctx context.Context, id workflow.RunID, version int) error {
			err := b.Move(ctx, id, version)
			if c, ok := grab(ctx, b, id); ok && err == nil {
				_, _, err = b.Admit(ctx, backend.Admission{Run: id, Lease: c.Lease, Keys: []journal.LimitKey{{Key: "a", Max: 1}}})
			}
			return err
		}}
	}},
	{"an admission does not see that its run was moved", []string{"limits/a-run-moved-before-its-admission-is-given-back"}, always(on{
		admission: func(a *backend.Admission) { a.Pin = 0 },
	})},
	{"a continue gives the slots back", []string{"limits/continue-keeps-slots"}, func(b *memory.Backend) on {
		return on{settle: func(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
			if s.Continue != nil {
				_, _, _ = b.Admit(ctx, backend.Admission{Run: s.Run, Lease: l})
			}
			return b.Settle(ctx, l, s)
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
	{"a MaxOf answer is ignored", []string{"limits/maxof-typed-answers", "limits/a-cap-raised-at-admission-frees-the-others"}, admission(func(a *backend.Admission) { a.Max = nil })},
	{"a failed run counts as a holder", []string{"limits/holding-counts-queued-and-running"}, func(b *memory.Backend) on {
		return on{holding: func(ctx context.Context, key string) (int, backend.Limit, error) {
			n, l, err := b.Holding(ctx, key)
			p, _ := b.Query(ctx, backend.RunQuery{Statuses: []workflow.RunStatus{journal.RunFailed}})
			return n + len(p.Runs), l, err
		}}
	}},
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
	{"SetLimit writes nothing", []string{"limits/set-limit-frees-the-waiters", "limits/a-cap-says-where-it-came-from", "limits/a-lifted-cap-frees-every-waiter", "create/skip-when-full-reads-the-stored-cap"},
		always(on{nothing: "SetLimit"})},
	{"every run is admitted", []string{"limits/who-waits-and-who-holds", "limits/at-most-n-under-concurrent-claims", "limits/refused-admit-waits-for-a-slot"}, always(on{
		admit: func(context.Context, backend.Admission) (bool, []journal.Change, error) { return true, nil, nil }})},
}
