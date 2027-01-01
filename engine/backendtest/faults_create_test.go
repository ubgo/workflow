package backendtest_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// meet holds the first of two that wait on it until the second is there.
type meet struct {
	once  sync.Once
	n     atomic.Int32
	there chan struct{}
}

func (m *meet) wait() {
	m.once.Do(func() { m.there = make(chan struct{}) })
	if m.n.Add(1) == 2 {
		close(m.there)
	}
	select {
	case <-m.there:
	case <-time.After(20 * time.Second):
		// Nobody else came: the fault does not show, so the case passes, and
		// that fails TestEveryFaultFails.
	}
}

// fullNow is a skip judged by a read of its own.
func fullNow(ctx context.Context, b *memory.Backend, runs []backend.NewRun) error {
	for _, r := range runs {
		for _, k := range r.Limits {
			n, l, err := b.Holding(ctx, k.Key)
			if err != nil {
				return err
			}
			if !l.Valid() {
				l = backend.MaxRuns(k.Max)
			}
			if c, capped := l.N(); k.SkipWhenFull && capped && n >= c {
				return workflow.ErrSkipped
			}
		}
	}
	return nil
}

var createFaults = []fault{
	{"a free key names no run", []string{"create/a-free-key-names-its-newest-run"}, row(func(r *backend.RunRow) {
		if r.Key != "" && r.Status.Ended() {
			*r = backend.RunRow{}
		}
	})},
	{"a big create is made in parts", []string{"create/many-runs-in-one-call"}, func(b *memory.Backend) on {
		return on{create: func(ctx context.Context, runs []backend.NewRun) (out []backend.Created, err error) {
			for part := range slices.Chunk(runs, 100) {
				cs, err := b.Create(ctx, part...)
				if err != nil {
					return nil, err
				}
				out = append(out, cs...)
			}
			return out, nil
		}}
	}},
	{"a create makes its runs one by one", []string{"create/several-runs-all-or-none", "create/a-group-all-or-none"}, func(b *memory.Backend) on {
		return on{create: func(ctx context.Context, runs []backend.NewRun) (out []backend.Created, err error) {
			for _, r := range runs {
				cs, err := b.Create(ctx, r)
				if err != nil {
					return nil, err
				}
				out = append(out, cs...)
			}
			return out, nil
		}}
	}},
	{"a key is looked up before the write", []string{"create/racing-starts-of-one-key"}, func(b *memory.Backend) on {
		var second meet
		return on{create: func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error) {
			for i, r := range runs {
				if _, err := b.Get(ctx, workflow.RunRef{Flow: r.Flow, Key: r.Key}); errors.Is(err, journal.ErrNotFound) {
					second.wait()    // another start of the race looks before this one writes
					runs[i].Key = "" // it saw no run of the key, so it makes one
				}
			}
			return b.Create(ctx, runs...)
		}}
	}},
	{"a start of an id that is there makes another run", []string{"create/one-id-is-one-run"}, func(b *memory.Backend) on {
		return on{newRun: func(r *backend.NewRun) {
			if _, err := b.Get(context.Background(), workflow.RunRef{ID: r.ID}); err == nil {
				r.ID = journal.NewRunID()
			}
		}}
	}},
	{"a key's input is not compared", []string{"create/existing-or-key-conflict"}, newRun(func(r *backend.NewRun) { r.LibraryKey = true })},
	{"a library key's input is compared", []string{"create/library-key-holds-its-identity"}, newRun(func(r *backend.NewRun) { r.LibraryKey, r.KeepKey = false, true })},
	{"KeepKey is ignored", []string{"create/key-after-the-end", "prune/ended-runs-and-kept-keys"}, newRun(func(r *backend.NewRun) { r.KeepKey = false })},
	{"an old run made again takes its key back", []string{"create/an-old-id-leaves-the-key"}, func(*memory.Backend) on {
		var old atomic.Value
		return on{created: func(c *backend.Created) {
			if c.Existing {
				old.Store(c.ID)
			}
		}, row: func(r *backend.RunRow) {
			if id, ok := old.Load().(workflow.RunID); ok && r.Key != "" {
				r.ID = id
			}
		}}
	}},
	{"a time of a run is held in 64 bits", []string{"create/a-far-time-is-not-now"}, newRun(func(r *backend.NewRun) {
		if !r.DueAt.IsZero() {
			r.DueAt = time.Unix(0, r.DueAt.UnixNano())
		}
	})},
	{"every key is kept for good", []string{"create/key-after-the-end"}, newRun(func(r *backend.NewRun) { r.KeepKey = true })},
	{"a rehearsal is a real run", []string{"create/keeps-every-field"}, newRun(func(r *backend.NewRun) { r.Dry = false })},
	{"a run's labels are lost", []string{"create/keeps-every-field", "query/filters"}, newRun(func(r *backend.NewRun) { r.Labels = nil })},
	{"a long label is cut", []string{"create/keeps-the-longest-names"}, newRun(func(r *backend.NewRun) {
		cut := map[string]string{}
		for name, v := range r.Labels {
			cut[name] = v[:min(len(v), 255)]
		}
		r.Labels = cut
	})},
	{"a long queue's name is cut", []string{"create/keeps-the-longest-names"}, newRun(func(r *backend.NewRun) { r.Queue = r.Queue[:min(len(r.Queue), 64)] })},
	{"a run's writer is lost", []string{"create/keeps-every-field", "claim/begun-says-where-the-run-is"}, newRun(func(r *backend.NewRun) { r.Writer = "" })},
	{"a rehearsal's name is lost", []string{"create/keeps-every-field"}, newRun(func(r *backend.NewRun) { r.Label = "" })},
	{"a row does not say who started the run", []string{"create/keeps-every-field"}, row(func(r *backend.RunRow) { r.Source = "" })},
	{"a row does not say which tick started the run", []string{"create/keeps-every-field"}, row(func(r *backend.RunRow) { r.Tick = time.Time{} })},
	{"a delayed start is due now", []string{"create/delayed-start-waits-for-its-time"}, newRun(func(r *backend.NewRun) { r.DueAt = time.Time{} })},
	{"a start's first signal is lost", []string{"create/first-signal-is-kept"}, newRun(func(r *backend.NewRun) { r.Signal = nil })},
	{"version 0 is version 1", []string{"create/version-0-takes-the-current"}, newRun(func(r *backend.NewRun) { r.Version = max(r.Version, 1) })},
	{"a version's defaults are not kept", []string{"create/version-0-takes-the-defaults"}, always(on{request: func(r *backend.ClaimRequest) {
		for _, f := range r.Flows {
			for i := range f.Versions {
				f.Versions[i].Queue, f.Versions[i].SkipWhenFull = "", false
			}
		}
	}})},
	{"a Ref of a version gets no defaults", []string{"create/a-ref-of-a-version-takes-its-defaults", "child/goes-to-the-queue-of-its-flow"}, newRun(func(r *backend.NewRun) { r.FlowDefaults = false })},
	{"a ramp is ignored", []string{"create/version-0-follows-a-ramp"}, always(on{op: func(op *backend.FlowVersionOp) { op.Ramp = 0 }})},
	{"a full limit is looked up before the write", []string{"create/skip-when-full-is-one-write"}, func(b *memory.Backend) on {
		var second meet
		return on{create: func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error) {
			if err := fullNow(ctx, b, runs); err != nil {
				return nil, err
			}
			second.wait() // as above
			for i := range runs {
				for j := range runs[i].Limits {
					runs[i].Limits[j].SkipWhenFull = false
				}
			}
			return b.Create(ctx, runs...)
		}}
	}},
	{"a full limit is judged before the key", []string{"create/skip-when-full-reads-the-stored-cap"}, func(b *memory.Backend) on {
		return on{create: func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error) {
			if err := fullNow(ctx, b, runs); err != nil {
				return nil, err
			}
			return b.Create(ctx, runs...)
		}}
	}},
}
