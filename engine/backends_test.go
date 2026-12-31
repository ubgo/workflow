package engine_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// misbehaviour is what a faulty Backend method does on its first call.
type misbehaviour int

const (
	fails misbehaviour = iota
	panics
	hangs
	twice // the call is sent to the store twice (Settle only)
)

func (m misbehaviour) String() string { return [...]string{"fails", "panics", "hangs", "twice"}[m] }

// faulty wraps memory; the method it names misbehaves on its first call.
type faulty struct {
	*Backend
	method string
	how    misbehaviour
	hit    atomic.Bool
	armed  atomic.Bool // faults begin once the worker has started
	renews toldCount   // the renewals asked for
}

// fault reports whether this call misbehaves, and does what fails, panics
// and hangs do.
func (f *faulty) fault(ctx context.Context, method string) error {
	if method != f.method || f.how == twice || !f.armed.Load() || !f.hit.CompareAndSwap(false, true) {
		return nil
	}
	switch f.how {
	case panics:
		panic("backend broke in " + method)
	case hangs:
		<-ctx.Done()
		return ctx.Err()
	}
	return fmt.Errorf("%s: store unreachable", method)
}

func (f *faulty) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	if err := f.fault(ctx, "Claim"); err != nil {
		return nil, nil, err
	}
	return f.Backend.Claim(ctx, req)
}

func (f *faulty) Renew(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	f.renews.Add(1)
	if err := f.fault(ctx, "Renew"); err != nil {
		return false, err
	}
	return f.Backend.Renew(ctx, run, l, d)
}

func (f *faulty) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	if err := f.fault(ctx, "Settle"); err != nil {
		return nil, err
	}
	cs, err := f.Backend.Settle(ctx, l, s)
	if f.method == "Settle" && f.how == twice && f.armed.Load() && f.hit.CompareAndSwap(false, true) {
		if _, again := f.Backend.Settle(ctx, l, s); !errors.Is(again, journal.ErrLeaseLost) {
			return nil, fmt.Errorf("a second settle under one lease was taken: %v", again)
		}
	}
	return cs, err
}

func (f *faulty) Admit(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
	if err := f.fault(ctx, "Admit"); err != nil {
		return false, nil, err
	}
	return f.Backend.Admit(ctx, a)
}

func (f *faulty) Now(ctx context.Context) (time.Time, error) {
	if err := f.fault(ctx, "Now"); err != nil {
		return time.Time{}, err
	}
	return f.Backend.Now(ctx)
}

func (f *faulty) Snapshot(ctx context.Context, run journal.RunID) (journal.Snapshot, error) {
	if err := f.fault(ctx, "Snapshot"); err != nil {
		return journal.Snapshot{}, err
	}
	return f.Backend.Snapshot(ctx, run)
}

func (f *faulty) Put(ctx context.Context, run journal.RunID, l journal.Lease, recs ...journal.Record) error {
	if err := f.fault(ctx, "Put"); err != nil {
		return err
	}
	return f.Backend.Put(ctx, run, l, recs...)
}

func (f *faulty) Create(ctx context.Context, nr ...backend.NewRun) ([]backend.Created, error) {
	if err := f.fault(ctx, "Create"); err != nil {
		return nil, err
	}
	return f.Backend.Create(ctx, nr...)
}

func (f *faulty) FireDue(ctx context.Context, n int) ([]backend.ScheduleRow, error) {
	if err := f.fault(ctx, "FireDue"); err != nil {
		return nil, err
	}
	return f.Backend.FireDue(ctx, n)
}

func (f *faulty) Advance(ctx context.Context, flow, name string, prev, next, tick time.Time, run workflow.RunID) (bool, error) {
	if err := f.fault(ctx, "Advance"); err != nil {
		return false, err
	}
	return f.Backend.Advance(ctx, flow, name, prev, next, tick, run)
}

// noPrune hides the memory backend's Pruner.
type noPrune struct{ backend.Backend }

// Backend is the memory backend, which tells of each write. A claim that found
// nothing changed nothing, and is not told: see looks.
type Backend struct{ *memory.Backend }

func newBackend(opts ...memory.Option) *Backend { return &Backend{memory.New(opts...)} }

func (b *Backend) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	defer changed()
	return b.Backend.Create(ctx, runs...)
}

func (b *Backend) Claim(ctx context.Context, q backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	got, cs, err := b.Backend.Claim(ctx, q)
	if len(got)+len(cs) > 0 {
		changed()
	}
	return got, cs, err
}

func (b *Backend) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	defer changed()
	return b.Backend.Settle(ctx, l, s)
}

func (b *Backend) Put(ctx context.Context, run workflow.RunID, l journal.Lease, recs ...journal.Record) error {
	defer changed()
	return b.Backend.Put(ctx, run, l, recs...)
}

func (b *Backend) Admit(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
	defer changed()
	return b.Backend.Admit(ctx, a)
}

func (b *Backend) Reset(ctx context.Context, run workflow.RunID, l journal.Lease, req journal.ResetRequest) ([]journal.Change, error) {
	defer changed()
	return b.Backend.Reset(ctx, run, l, req)
}

func (b *Backend) Deliver(ctx context.Context, run workflow.RunID, sig journal.Record) ([]journal.Change, error) {
	defer changed()
	return b.Backend.Deliver(ctx, run, sig)
}

func (b *Backend) Resume(ctx context.Context, run workflow.RunID) ([]journal.Change, error) {
	defer changed()
	return b.Backend.Resume(ctx, run)
}

func (b *Backend) Cancel(ctx context.Context, run workflow.RunID) ([]journal.Change, error) {
	defer changed()
	return b.Backend.Cancel(ctx, run)
}

func (b *Backend) CancelMatching(ctx context.Context, q backend.RunQuery) (int, []journal.Change, error) {
	defer changed()
	return b.Backend.CancelMatching(ctx, q)
}

func (b *Backend) Advance(ctx context.Context, flow, name string, prev, next, tick time.Time, run workflow.RunID) (bool, error) {
	defer changed()
	return b.Backend.Advance(ctx, flow, name, prev, next, tick, run)
}

// looks is a backend that counts the claims that begin: a worker's looks for
// work. A test that says a worker does not do a thing waits for a few of its
// looks, however long they take, and not for a time.
type looks struct {
	*Backend
	begun toldCount
	full  toldCount // looks with no room to claim into: every slot taken, or a drain
	mu    sync.Mutex
	by    map[string]int // begun, by node
}

func (b *looks) Claim(ctx context.Context, q backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	b.begun.Add(1)
	if q.Max == 0 {
		b.full.Add(1)
	}
	b.mu.Lock()
	if b.by == nil {
		b.by = map[string]int{}
	}
	b.by[q.Node]++
	b.mu.Unlock()
	changed()
	return b.Backend.Claim(ctx, q)
}

func (b *looks) of(node string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.by[node]
}

// more waits until each node began n more looks: all but the last of them are
// over by then. It gives up when ctx ends.
func (b *looks) more(ctx context.Context, n int, nodes ...string) bool {
	for _, node := range nodes {
		from := b.of(node)
		if !within(ctx, waitMax, func() bool { return b.of(node) >= from+n }) {
			return false
		}
	}
	return true
}
