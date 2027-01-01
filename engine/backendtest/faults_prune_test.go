package backendtest_test

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
)

var pruneFaults = []fault{
	{"a pruned kept key forgets its input", []string{"prune/kept-key-remembers-its-input"}, func(b *memory.Backend) on {
		return on{newRun: func(r *backend.NewRun) {
			if was, err := b.Get(context.Background(), workflow.RunRef{Flow: r.Flow, Key: r.Key}); err == nil && was.Instance == "" {
				r.InputFP = was.InputFP
			}
		}}
	}},
	{"a kept key is never forgotten", []string{"prune/a-kept-key-is-forgotten-in-time"}, func(b *memory.Backend) on {
		return on{prune: func(ctx context.Context, r backend.PruneRequest) (int, error) {
			r.KeysBefore = time.Time{}
			return b.Prune(ctx, r)
		}}
	}},
	{"a kept key is forgotten at once", []string{"prune/a-kept-key-is-forgotten-in-time"}, func(b *memory.Backend) on {
		return on{prune: func(ctx context.Context, r backend.PruneRequest) (int, error) {
			r.KeysBefore = r.Before
			return b.Prune(ctx, r)
		}}
	}},
	{"a child goes before its parent", []string{"prune/a-tree-goes-from-its-root", "prune/never-a-child-a-live-run-points-at"}, func(b *memory.Backend) on {
		gone := map[workflow.RunID]bool{} // each child, and whether Prune took it
		return on{
			newRun: func(r *backend.NewRun) {
				if r.Parent != nil {
					gone[r.ID] = false
				}
			},
			prune: func(ctx context.Context, r backend.PruneRequest) (int, error) {
				for id, was := range gone {
					if !was && status(ctx, b, id).Ended() {
						gone[id] = true
						return 1, nil
					}
				}
				return b.Prune(ctx, r)
			},
			row: func(r *backend.RunRow) {
				if gone[r.ID] { // as a kept key reads once its run is gone
					r.Instance = ""
				}
			},
		}
	}},
	{"a made run's key is forgotten by its own age", []string{"prune/a-made-runs-key-outlives-its-maker"}, newRun(func(nr *backend.NewRun) { nr.MadeBy = "" })},
	{"an undo goes before the run it undid", []string{"prune/an-undo-stays-with-the-run-it-undid"}, newRun(func(nr *backend.NewRun) { nr.UndoOf = "" })},
	{"Prune does not hear of an undo", []string{"prune/a-run-ages-from-its-last-undo"}, func(*memory.Backend) on { return on{deafToUndo: true} }},
	{"Prune has no bound", []string{"prune/up-to-n-ended-before-the-cut-off"}, func(b *memory.Backend) on {
		return on{prune: func(ctx context.Context, r backend.PruneRequest) (int, error) { r.N = 1000; return b.Prune(ctx, r) }}
	}},
	{"Prune takes a run an operator holds", []string{"prune/a-run-an-operator-holds-stays"}, func(b *memory.Backend) on {
		h := holds{}
		return on{acquire: h.acquire(b), prune: func(ctx context.Context, req backend.PruneRequest) (int, error) {
			h.giveBack(ctx, b)
			return b.Prune(ctx, req)
		}}
	}},
	{"a limit key stays for ever", []string{"prune/a-limit-key-goes-with-its-last-run"}, func(b *memory.Backend) on {
		return on{holding: func(ctx context.Context, key string) (int, backend.Limit, error) {
			n, l, err := b.Holding(ctx, key)
			if !l.Valid() {
				l = backend.MaxRuns(1)
			}
			return n, l, err
		}}
	}},
	{"Prune ignores the cut-off", []string{"prune/up-to-n-ended-before-the-cut-off"}, func(b *memory.Backend) on {
		return on{prune: func(ctx context.Context, req backend.PruneRequest) (int, error) {
			req.Before = time.Now().Add(1e6 * time.Hour)
			return b.Prune(ctx, req)
		}}
	}},
}
