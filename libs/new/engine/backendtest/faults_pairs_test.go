package backendtest_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

var pairFaults = []fault{
	{"a second start with KeepKey keeps the key", []string{"pairs/a-key-is-kept-as-its-first-start-said"}, func(b *memory.Backend) on {
		return on{store: &keptByAnyStart{Backend: b, kept: map[string]workflow.RunID{}}}
	}},
	{"the slot of a schedule counts the runs of its flow", []string{"pairs/a-slot-counts-the-runs-that-name-it"}, func(b *memory.Backend) on {
		return on{create: func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error) {
			if len(runs) == 1 && slices.ContainsFunc(runs[0].Limits, func(k journal.LimitKey) bool { return k.SkipWhenFull && backend.ReservedLimit(k.Key) }) {
				if p, err := b.Query(ctx, backend.RunQuery{Flow: runs[0].Flow}); err != nil || len(p.Runs) > 0 {
					return nil, errors.Join(fmt.Errorf("%w: a run of the flow goes on", workflow.ErrSkipped), err)
				}
			}
			return b.Create(ctx, runs...)
		}}
	}},
	{"a run is read with the queue its version has today", []string{"pairs/a-delayed-run-keeps-the-version-and-queue-of-its-start"}, func(*memory.Backend) on {
		var mu sync.Mutex
		today := map[string]string{}
		return on{
			request: func(r *backend.ClaimRequest) {
				mu.Lock()
				defer mu.Unlock()
				for name, f := range r.Flows {
					for _, v := range f.Versions {
						if v.Queue != "" {
							today[fmt.Sprint(name, v.Version)] = v.Queue
						}
					}
				}
			},
			row: func(r *backend.RunRow) {
				mu.Lock()
				defer mu.Unlock()
				if q, ok := today[fmt.Sprint(r.Flow, r.Pin)]; ok {
					r.Queue = q
				}
			},
		}
	}},
	{"ReleaseWhileWaiting is not read", []string{"pairs/release-while-waiting-counts-from-the-next-admission"}, always(on{admission: func(a *backend.Admission) {
		a.Keys = slices.Clone(a.Keys)
		for i := range a.Keys {
			a.Keys[i].ReleaseWhileWaiting = false
		}
	}})},
}

// keptByAnyStart keeps a key as soon as one start of it asked for that, also one that
// made no run.
type keptByAnyStart struct {
	*memory.Backend
	mu   sync.Mutex
	kept map[string]workflow.RunID
}

func (b *keptByAnyStart) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(runs) == 1 && runs[0].Key != "" {
		if id, ok := b.kept[runs[0].Flow+"/"+runs[0].Key]; ok {
			if r, err := b.Get(ctx, workflow.RunRef{ID: id}); err == nil {
				return []backend.Created{{ID: id, Existing: true, Status: r.Status}}, nil
			}
		}
	}
	cs, err := b.Backend.Create(ctx, runs...)
	if err == nil && len(runs) == 1 && runs[0].KeepKey {
		b.kept[runs[0].Flow+"/"+runs[0].Key] = cs[0].ID
	}
	return cs, err
}
