package backendtest_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// always is a fault that keeps no state.
func always(o on) func(*memory.Backend) on { return func(*memory.Backend) on { return o } }

// newRun is a fault that changes what Create is given.
func newRun(change func(*backend.NewRun)) func(*memory.Backend) on { return always(on{newRun: change}) }

// row is a fault that changes every row read.
func row(change func(*backend.RunRow)) func(*memory.Backend) on { return always(on{row: change}) }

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
	case <-time.After(20 * time.Second): // nobody else came: the fault does not show, and the case passes, which fails the table
	}
}

var createFaults = []fault{
	{"a delayed start is due now", []string{"create/delayed-start-waits-for-its-time"}, newRun(func(r *backend.NewRun) { r.DueAt = time.Time{} })},
	{"a start's first signal is lost", []string{"create/first-signal-is-kept"}, newRun(func(r *backend.NewRun) { r.Signal = nil })},
	{"a rehearsal is a real run", []string{"create/keeps-every-field"}, newRun(func(r *backend.NewRun) { r.Dry = false })},
	{"a run's labels are lost", []string{"create/keeps-every-field", "query/filters"}, newRun(func(r *backend.NewRun) { r.Labels = nil })},
	{"a run's writer is lost", []string{"create/keeps-every-field", "claim/begun-says-where-the-run-is"}, newRun(func(r *backend.NewRun) { r.Writer = "" })},
	{"a rehearsal's name is lost", []string{"create/keeps-every-field"}, newRun(func(r *backend.NewRun) { r.Label = "" })},
	{"a row does not say who started the run", []string{"create/keeps-every-field"}, row(func(r *backend.RunRow) { r.Source = "" })},
	{"a row does not say which tick started the run", []string{"create/keeps-every-field"}, row(func(r *backend.RunRow) { r.Tick = time.Time{} })},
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
	{"every key is kept for good", []string{"create/key-after-the-end"}, newRun(func(r *backend.NewRun) { r.KeepKey = true })},
	{"a key's input is not compared", []string{"create/existing-or-key-conflict"}, newRun(func(r *backend.NewRun) { r.LibraryKey = true })},
	{"a library key's input is compared", []string{"create/library-key-holds-its-identity"}, newRun(func(r *backend.NewRun) { r.LibraryKey, r.KeepKey = false, true })},
	{"version 0 is version 1", []string{"create/version-0-takes-the-current"}, newRun(func(r *backend.NewRun) { r.Version = max(r.Version, 1) })},
	{"a ramp is ignored", []string{"create/version-0-follows-a-ramp"}, always(on{op: func(op *backend.FlowVersionOp) { op.Ramp = 0 }})},
	{"a Ref of a version gets no defaults", []string{"create/a-ref-of-a-version-takes-its-defaults", "child/goes-to-the-queue-of-its-flow"}, newRun(func(r *backend.NewRun) { r.FlowDefaults = false })},
	{"a version's defaults are not kept", []string{"create/version-0-takes-the-defaults"}, always(on{request: func(r *backend.ClaimRequest) {
		for _, f := range r.Flows {
			for i := range f.Versions {
				f.Versions[i].Queue, f.Versions[i].Priority, f.Versions[i].SkipWhenFull = "", 0, false
			}
		}
	}})},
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
	{"a start of an id that is there makes another run", []string{"create/one-id-is-one-run"}, func(b *memory.Backend) on {
		return on{newRun: func(r *backend.NewRun) {
			if _, err := b.Get(context.Background(), workflow.RunRef{ID: r.ID}); err == nil {
				r.ID = journal.NewRunID()
			}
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
	{"the store keeps the caller's input", []string{"memory/arguments-are-copied"}, func(*memory.Backend) on {
		held := map[workflow.RunID][]byte{}
		return on{newRun: func(r *backend.NewRun) { held[r.ID] = r.Input }, view: func(v *journal.View) { v.StartInput = held[v.Run] }}
	}},
	{"a row is the store's own", []string{"memory/answers-are-copies"}, func(*memory.Backend) on {
		held := map[workflow.RunID][]journal.Waiting{}
		return on{row: func(r *backend.RunRow) {
			if len(r.Waits) == 0 {
				return
			}
			if held[r.ID] == nil {
				held[r.ID] = r.Waits
			}
			r.Waits = held[r.ID]
		}}
	}},
	{"a pruned kept key forgets its input", []string{"prune/kept-key-remembers-its-input"}, func(b *memory.Backend) on {
		return on{newRun: func(r *backend.NewRun) {
			if was, err := b.Get(context.Background(), workflow.RunRef{Flow: r.Flow, Key: r.Key}); err == nil && was.Instance == "" {
				r.InputFP = was.InputFP
			}
		}}
	}},
	{"a pruned run is not said to be pruned", []string{"child/pruned-starts-nothing", "child/run-is-gone-is-a-failed-end", "prune/ended-runs-and-kept-keys"},
		always(on{created: func(c *backend.Created) { c.Pruned = false }})},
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

var childFaults = []fault{
	{"a new child that waits for the old one is answered as made", []string{"child/a-new-one-waits-for-the-old-one"}, always(on{created: func(c *backend.Created) {
		if c.ID == "" {
			c.Stopping = false
		}
	}})},
	{"a new child that waits for the old one names a run", []string{"child/a-new-one-waits-for-the-old-one"}, always(on{created: func(c *backend.Created) {
		if c.ID == "" && c.Stopping {
			c.ID = "r_none"
		}
	}})},
	{"a call made again finds its child as it ended", []string{"child/started-again-by-its-call"}, newRun(func(r *backend.NewRun) { r.KeepDone = true })},
	{"a row does not say who called the run", []string{"child/started-again-by-its-call"}, row(func(r *backend.RunRow) { r.Parent = nil })},
	{"KeepDone is ignored", []string{"child/kept-done-delivers-its-end", "child/a-kept-run-below-is-not-asked"}, newRun(func(r *backend.NewRun) { r.KeepDone = false })},
	{"a child started again draws its side of a ramp anew", []string{"child/started-again-keeps-its-side-of-a-ramp"}, func(*memory.Backend) on {
		n := 0
		return on{newRun: func(r *backend.NewRun) {
			if r.Parent != nil && r.Version == 0 {
				r.Version, n = 1+n%2, n+1
			}
		}}
	}},
	{"a child's queue is lost", []string{"child/goes-to-the-queue-of-its-flow"}, newRun(func(r *backend.NewRun) {
		if r.Parent != nil {
			r.Queue = ""
		}
	})},
	{"DropSignals is ignored", []string{"child/signals-taken-are-offered-again"}, newRun(func(r *backend.NewRun) { r.DropSignals = false })},
	{"a child started again loses the signals it took", []string{"child/signals-taken-are-offered-again"}, newRun(func(r *backend.NewRun) { r.DropSignals = true })},
	{"a running child is said to be queued", []string{"child/still-running-is-not-taken-over"}, always(on{created: func(c *backend.Created) {
		if c.Status == journal.RunRunning {
			c.Status = journal.RunQueued
		}
	}})},
	{"a child's end reaches no parent", []string{"child/end-wakes-its-parent", "prune/never-a-child-a-live-run-points-at"},
		newRun(func(r *backend.NewRun) { r.Parent = nil })},
	{"no cancel reaches the children", []string{"child/cancelled-with-its-parent"}, newRun(func(r *backend.NewRun) {
		if r.Parent != nil {
			r.Parent.Detached = true
		}
	})},
	{"a detached child is cancelled too", []string{"child/cancelled-with-its-parent"}, newRun(func(r *backend.NewRun) {
		if r.Parent != nil {
			r.Parent.Detached = false
		}
	})},
	{"a child's end wakes whatever its parent waits for", []string{"child/end-to-an-old-attempt-is-history", "continue/late-child-end-is-history"}, childEndsWake},
	{"a changed child has failed", []string{"changed/child-stops-the-parent-waiting-on-it"}, always(on{settled: func(s *journal.Settlement) {
		if s.Status == journal.RunChanged {
			s.Status = journal.RunFailed
		}
	}})},
	{"a changed run does not say which child stopped it", []string{"changed/child-stops-the-parent-waiting-on-it"}, row(func(r *backend.RunRow) { r.ChangedBy = "" })},
	{"a changed child's resume leaves its parent changed", []string{"changed/acts-on-the-child-wake-the-parent"}, childResumedAlone},
	{"a changed child stops every parent", []string{"changed/parent-not-waiting-on-it-goes-on"}, childStopsAll},
	{"a group's Done comes twice", []string{"group/racing-ends-done-once", "group/report-each"}, always(on{snapshot: func(s *journal.Snapshot) {
		for _, r := range s.Records {
			if r.Kind == journal.KindSignal && strings.HasPrefix(r.ID, "~group/") {
				r.Key, r.Seq = r.Key+"x", r.Seq+1
				s.Records = append(s.Records, r)
				return
			}
		}
	}})},
	{"a failed child is never reset alone", []string{"group/take-back-before-done"}, func(b *memory.Backend) on {
		return on{reset: func(ctx context.Context, id workflow.RunID, l journal.Lease, req journal.ResetRequest) ([]journal.Change, error) {
			if r, _ := b.Get(ctx, workflow.RunRef{ID: id}); r.Parent != nil {
				return nil, journal.ErrMisuse
			}
			return b.Reset(ctx, id, l, req)
		}}
	}},
	{"a reset refused for a taken end says nothing", []string{"group/take-back-after-done-refused", "reset/child-alone-withdraws-its-end"},
		always(on{forgives: "Reset"})},
	{"a resume refused for a taken end says nothing", []string{"reset/child-alone-withdraws-its-end", "resume/failed-and-changed-only", "child/is-not-resumed-after-a-refund-above"}, always(on{forgives: "Resume"})},
}

// childEndsWake delivers a child's end as a signal like any other.
func childEndsWake(b *memory.Backend) on {
	return on{settle: func(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
		r, _ := b.Get(ctx, workflow.RunRef{ID: s.Run})
		_, err := b.Settle(ctx, l, s)
		if err == nil && r.Parent != nil && s.Status.Ended() {
			_, _ = b.Deliver(ctx, r.Parent.Run, journal.Record{ID: "~child", Output: []byte(`{}`)})
		}
		return nil, err
	}}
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

// counter numbers the runs of faults that order them.
var counter atomic.Int64
