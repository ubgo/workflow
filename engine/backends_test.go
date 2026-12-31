package engine_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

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

// hooked is a Backend whose methods a test may change, each by a func: nil is the
// memory backend's own. The passes of all workers call the funcs at once, so what
// one of them keeps is atomic or has a lock.
type hooked struct {
	*Backend
	before func(ctx context.Context, method string) error // asked first by every method below but Has: an error is the method's answer

	has       func(c backend.Capability) bool
	now       func(ctx context.Context) (time.Time, error)
	get       func(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error)
	create    func(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error)
	claim     func(ctx context.Context, q backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error)
	renew     func(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error)
	put       func(ctx context.Context, run workflow.RunID, l journal.Lease, recs ...journal.Record) error
	settle    func(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error)
	reset     func(ctx context.Context, run workflow.RunID, l journal.Lease, req journal.ResetRequest) ([]journal.Change, error)
	cancel    func(ctx context.Context, run workflow.RunID) ([]journal.Change, error)
	heartbeat func(ctx context.Context, n backend.NodeInfo) error
	lacked    func(ctx context.Context, q backend.LackedQuery) (backend.LackedPage, error)
}

func (h *hooked) ask(ctx context.Context, method string) error {
	if h.before == nil {
		return nil
	}
	return h.before(ctx, method)
}

func (h *hooked) Has(c backend.Capability) bool {
	if h.has != nil {
		return h.has(c)
	}
	return h.Backend.Has(c)
}

func (h *hooked) Now(ctx context.Context) (time.Time, error) {
	if err := h.ask(ctx, "Now"); err != nil {
		return time.Time{}, err
	}
	if h.now != nil {
		return h.now(ctx)
	}
	return h.Backend.Now(ctx)
}

func (h *hooked) Get(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	if err := h.ask(ctx, "Get"); err != nil {
		return backend.RunRow{}, err
	}
	if h.get != nil {
		return h.get(ctx, ref)
	}
	return h.Backend.Get(ctx, ref)
}

func (h *hooked) Snapshot(ctx context.Context, run workflow.RunID) (journal.Snapshot, error) {
	if err := h.ask(ctx, "Snapshot"); err != nil {
		return journal.Snapshot{}, err
	}
	return h.Backend.Snapshot(ctx, run)
}

func (h *hooked) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	if err := h.ask(ctx, "Create"); err != nil {
		return nil, err
	}
	if h.create != nil {
		return h.create(ctx, runs...)
	}
	return h.Backend.Create(ctx, runs...)
}

func (h *hooked) Claim(ctx context.Context, q backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	if err := h.ask(ctx, "Claim"); err != nil {
		return nil, nil, err
	}
	if h.claim != nil {
		return h.claim(ctx, q)
	}
	return h.Backend.Claim(ctx, q)
}

func (h *hooked) Admit(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
	if err := h.ask(ctx, "Admit"); err != nil {
		return false, nil, err
	}
	return h.Backend.Admit(ctx, a)
}

func (h *hooked) Renew(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	if err := h.ask(ctx, "Renew"); err != nil {
		return false, err
	}
	if h.renew != nil {
		return h.renew(ctx, run, l, d)
	}
	return h.Backend.Renew(ctx, run, l, d)
}

func (h *hooked) Put(ctx context.Context, run workflow.RunID, l journal.Lease, recs ...journal.Record) error {
	if err := h.ask(ctx, "Put"); err != nil {
		return err
	}
	if h.put != nil {
		return h.put(ctx, run, l, recs...)
	}
	return h.Backend.Put(ctx, run, l, recs...)
}

func (h *hooked) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	if err := h.ask(ctx, "Settle"); err != nil {
		return nil, err
	}
	if h.settle != nil {
		return h.settle(ctx, l, s)
	}
	return h.Backend.Settle(ctx, l, s)
}

func (h *hooked) Reset(ctx context.Context, run workflow.RunID, l journal.Lease, req journal.ResetRequest) ([]journal.Change, error) {
	if err := h.ask(ctx, "Reset"); err != nil {
		return nil, err
	}
	if h.reset != nil {
		return h.reset(ctx, run, l, req)
	}
	return h.Backend.Reset(ctx, run, l, req)
}

func (h *hooked) Deliver(ctx context.Context, run workflow.RunID, sig journal.Record) ([]journal.Change, error) {
	if err := h.ask(ctx, "Deliver"); err != nil {
		return nil, err
	}
	return h.Backend.Deliver(ctx, run, sig)
}

func (h *hooked) Cancel(ctx context.Context, run workflow.RunID) ([]journal.Change, error) {
	if err := h.ask(ctx, "Cancel"); err != nil {
		return nil, err
	}
	if h.cancel != nil {
		return h.cancel(ctx, run)
	}
	return h.Backend.Cancel(ctx, run)
}

func (h *hooked) FireDue(ctx context.Context, n int) ([]backend.ScheduleRow, error) {
	if err := h.ask(ctx, "FireDue"); err != nil {
		return nil, err
	}
	return h.Backend.FireDue(ctx, n)
}

func (h *hooked) Advance(ctx context.Context, flow, name string, prev, next, tick time.Time, run workflow.RunID) (bool, error) {
	if err := h.ask(ctx, "Advance"); err != nil {
		return false, err
	}
	return h.Backend.Advance(ctx, flow, name, prev, next, tick, run)
}

func (h *hooked) Heartbeat(ctx context.Context, n backend.NodeInfo) error {
	if err := h.ask(ctx, "Heartbeat"); err != nil {
		return err
	}
	if h.heartbeat != nil {
		return h.heartbeat(ctx, n)
	}
	return h.Backend.Heartbeat(ctx, n)
}

func (h *hooked) Lacked(ctx context.Context, q backend.LackedQuery) (backend.LackedPage, error) {
	if err := h.ask(ctx, "Lacked"); err != nil {
		return backend.LackedPage{}, err
	}
	if h.lacked != nil {
		return h.lacked(ctx, q)
	}
	return h.Backend.Lacked(ctx, q)
}

func (h *hooked) Leave(ctx context.Context, node string) error {
	if err := h.ask(ctx, "Leave"); err != nil {
		return err
	}
	return h.Backend.Leave(ctx, node)
}

// misbehaviour is what a call of a Backend method does in place of its work.
type misbehaviour int

const (
	fails misbehaviour = iota
	panics
	hangs // until its ctx ends
	twice // the call is sent to the store twice (Settle only, see misbehave)
)

func (m misbehaviour) String() string { return [...]string{"fails", "panics", "hangs", "twice"}[m] }

// fault makes one call go wrong: the first one while it is armed.
type fault struct {
	how   misbehaviour
	err   error // what a call that fails answers; nil: that the store is out of reach
	armed atomic.Bool
	hit   atomic.Bool // that call came
}

// once is a fault that is armed from the start.
func once(how misbehaviour) *fault {
	f := &fault{how: how}
	f.armed.Store(true)
	return f
}

// first reports whether this is the call to go wrong.
func (f *fault) first() bool { return f.armed.Load() && f.hit.CompareAndSwap(false, true) }

// strike goes wrong when this is the call to do so, and answers nil when it is not.
func (f *fault) strike(ctx context.Context, method string) error {
	if !f.first() {
		return nil
	}
	switch {
	case f.how == panics:
		panic("backend broke in " + method)
	case f.how == hangs:
		<-ctx.Done()
		return ctx.Err()
	case f.err != nil:
		return f.err
	}
	return fmt.Errorf("%s: store unreachable", method)
}

// in is a hooked's before with the fault in one method.
func (f *fault) in(method string) func(ctx context.Context, method string) error {
	return func(ctx context.Context, m string) error {
		if m != method {
			return nil
		}
		return f.strike(ctx, m)
	}
}
