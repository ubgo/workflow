package memory

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// operatorLease is how long an operator's lease lasts without a write.
const operatorLease = 5 * time.Minute

// Create implements engine.Backend.
func (b *Backend) Create(ctx context.Context, runs ...engine.NewRun) ([]engine.Created, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]engine.Created, 0, len(runs))
	for _, nr := range runs {
		c, err := b.create(ctx, nr)
		if err != nil {
			return out, err
		}
		out = append(out, c)
	}
	return out, nil
}

// create makes one run, or finds the run its key names.
func (b *Backend) create(ctx context.Context, nr engine.NewRun) (engine.Created, error) {
	if nr.Key != "" {
		c, done, err := b.byKey(nr)
		if err != nil || done && nr.Parent == nil {
			return c, err
		}
		if done && (nr.Refused == nil || !c.Pruned && b.startedFor(c.ID, nr.Parent)) {
			return b.childAgain(ctx, c, nr)
		}
	}
	if nr.Refused != nil {
		cs, err := b.store.EndUnstarted(ctx, journal.Unstarted{Flow: nr.Flow, Key: nr.Key, Err: nr.Refused}, nr.Parent, b.clock.Now())
		return engine.Created{Status: journal.RunFailed, Existing: true, Changes: cs}, err
	}
	version, err := b.pinFor(nr)
	if err != nil {
		return engine.Created{}, err
	}
	if nr.Version == 0 {
		if nr, err = b.rowDefaults(nr, version); err != nil {
			return engine.Created{}, err
		}
	}
	if err := b.skipWhenFull(nr.Limits); err != nil {
		return engine.Created{}, err
	}
	now := b.clock.Now()
	req := journal.BeginRequest{Run: nr.ID, Flow: nr.Flow, Key: nr.Key, Version: version, Input: nr.Input, InputFP: nr.InputFP, Codec: nr.Codec,
		Writer: nr.Writer, KeyHash: nr.KeyHash, Dry: nr.Dry, Label: nr.Label, Labels: nr.Labels, Now: now, Parent: nr.Parent,
		KeepDone: nr.KeepDone, DropSignals: nr.DropSignals, KeepCompensated: nr.KeepCompensated}
	bg, existed, err := b.store.Create(ctx, req)
	if err != nil {
		return engine.Created{}, err
	}
	st := b.runs[nr.ID]
	if !existed {
		if nr.Instance != "" {
			st.FirstInstance, st.Instance = nr.Instance, nr.Instance
		}
		st.DueAt = now
		if nr.DueAt.After(now) {
			st.DueAt, st.TimeoutFrom = nr.DueAt, nr.DueAt // a delayed run's timeout counts from its due time
		}
		b.meta[nr.ID] = &meta{keepKey: nr.KeepKey, library: nr.LibraryKey, source: nr.Source, tick: nr.Tick, queue: nr.Queue,
			priority: nr.Priority, limits: nr.Limits, reserved: reservedKeys(nr.Limits)}
		if nr.Signal != nil {
			if _, err := b.store.Deliver(ctx, nr.ID, *nr.Signal); err != nil {
				return engine.Created{}, err
			}
		}
	}
	if nr.Key != "" {
		b.keys[keyOf(nr.Flow, nr.Key)] = nr.ID
	}
	return engine.Created{ID: nr.ID, Existing: existed, Status: bg.Status, Changes: bg.Changes}, nil
}

// byKey finds the run a key names: done is true when the key names one that
// still holds it (or a pruned kept key), which the create returns.
func (b *Backend) byKey(nr engine.NewRun) (engine.Created, bool, error) {
	id, ok := b.keys[keyOf(nr.Flow, nr.Key)]
	if !ok {
		return engine.Created{}, false, nil
	}
	st := b.runs[id]
	if st == nil {
		return engine.Created{ID: id, Existing: true, Pruned: true, Status: b.pruned[id]}, true, nil
	}
	m := b.meta[id]
	if st.Status.Ended() && !m.keepKey && !m.library {
		return engine.Created{}, false, nil // the key is free again
	}
	if !nr.LibraryKey && nr.InputFP != st.StartFP && !bytes.Equal(nr.Input, st.StartInput) {
		return engine.Created{}, true, fmt.Errorf("%w (run %s)", journal.ErrKeyConflict, id)
	}
	return engine.Created{ID: id, Existing: true, Status: st.Status}, true, nil
}

// startedFor reports whether the run was started by this very call.
func (b *Backend) startedFor(id workflow.RunID, p *journal.Parent) bool {
	st := b.runs[id]
	return st != nil && st.Parent != nil && st.Parent.Address == p.Address
}

// childAgain is the create of a child whose key names a run: one that was
// pruned gives the parent's call a failed end, any other starts again by the
// store's rule.
func (b *Backend) childAgain(ctx context.Context, c engine.Created, nr engine.NewRun) (engine.Created, error) {
	if !c.Pruned {
		return b.startAgain(ctx, c.ID, nr)
	}
	var err error
	c.Changes, err = b.store.EndUnstarted(ctx, journal.Pruned(nr.Flow, nr.Key, c.ID, c.Status), nr.Parent, b.clock.Now())
	return c, err
}

// startAgain is a child's create for a parent's call made again.
func (b *Backend) startAgain(ctx context.Context, id workflow.RunID, nr engine.NewRun) (engine.Created, error) {
	st := b.runs[id]
	version := nr.Version
	if version == 0 {
		version = st.Pin
	}
	req := journal.BeginRequest{Run: id, Flow: nr.Flow, Key: st.Key, Version: version, Input: st.StartInput, InputFP: st.StartFP, Dry: st.Dry,
		Now: b.clock.Now(), Parent: nr.Parent, KeepDone: nr.KeepDone, DropSignals: nr.DropSignals, KeepCompensated: nr.KeepCompensated}
	was := st.Attempt
	bg, _, err := b.store.Create(ctx, req)
	if err != nil {
		return engine.Created{}, err
	}
	if st.Attempt != was { // started again: it wins its slots again
		b.release(id, false)
	}
	return engine.Created{ID: id, Existing: true, Status: bg.Status, Stopping: bg.Stopping, Changes: bg.Changes}, nil
}

// pinFor is a new run's pin: its own, or the flow row's current version (or
// the ramp's, for the share of runs a ramp takes).
func (b *Backend) pinFor(nr engine.NewRun) (int, error) {
	if nr.Version > 0 {
		return nr.Version, nil
	}
	f := b.flows[nr.Flow]
	if f == nil || f.current == 0 {
		return 0, fmt.Errorf("%w: flow %s has no current version yet: start a worker that serves it, or start the run with its Flow value", journal.ErrUnsupported, nr.Flow)
	}
	if f.ramp > 0 && rampShare(nr.ID) < f.rampPct {
		return f.ramp, nil
	}
	return f.current, nil
}

// rowDefaults gives a run pinned by the flow row (Version 0: a Ref start or
// a schedule tick) the defaults the row keeps for the version it is pinned
// to: the default queue and priority when the start names none. A Ref start
// of a version whose limits SkipWhenFull is refused, since only a host with
// the body can judge it; a library start (a tick) queues and is admitted at
// its first claim.
func (b *Backend) rowDefaults(nr engine.NewRun, version int) (engine.NewRun, error) {
	d := b.flows[nr.Flow].defaults[version]
	if d.SkipWhenFull && !nr.LibraryKey {
		return nr, fmt.Errorf("%w: flow %s limits its starts with SkipWhenFull, which a start without its body cannot judge: start it with its Flow value", journal.ErrUnsupported, nr.Flow)
	}
	if nr.Queue == "" {
		nr.Queue = d.Queue
	}
	if nr.Priority == 0 {
		nr.Priority = d.Priority
	}
	return nr, nil
}

// rampShare is a run's place, 0 to 99, in a ramp: from its id, so the same
// run always lands on the same side.
func rampShare(id workflow.RunID) int {
	h := uint32(2166136261)
	for i := 0; i < len(id); i++ {
		h = (h ^ uint32(id[i])) * 16777619
	}
	return int(h % 100)
}

// Get implements engine.Backend.
func (b *Backend) Get(_ context.Context, ref workflow.RunRef) (engine.RunRow, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	id := ref.ID
	if id == "" {
		var ok bool
		if id, ok = b.keys[keyOf(ref.Flow, ref.Key)]; !ok {
			return engine.RunRow{}, fmt.Errorf("%w: run %s", journal.ErrNotFound, ref)
		}
	}
	st := b.runs[id]
	if st == nil || ref.Flow != "" && st.Flow != ref.Flow {
		if s, ok := b.pruned[id]; ok {
			return engine.RunRow{ID: id, Flow: ref.Flow, Key: ref.Key, Status: s}, nil
		}
		return engine.RunRow{}, fmt.Errorf("%w: run %s", journal.ErrNotFound, ref)
	}
	return b.row(st), nil
}

// Resume implements engine.Backend.
func (b *Backend) Resume(ctx context.Context, id workflow.RunID) (cs []journal.Change, err error) {
	err = b.locked(func() error {
		if cs, err = b.store.Resume(ctx, id, b.clock.Now()); err != nil {
			return err
		}
		b.release(id, false)
		return nil
	})
	return cs, err
}

// Cancel implements engine.Backend.
func (b *Backend) Cancel(ctx context.Context, id workflow.RunID) (cs []journal.Change, err error) {
	err = b.locked(func() error { cs, err = b.store.Cancel(ctx, id, b.clock.Now()); return err })
	return cs, err
}

// Renew implements engine.Backend.
func (b *Backend) Renew(_ context.Context, run workflow.RunID, lease journal.Lease, d time.Duration) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.runs[run]
	if st == nil {
		return false, fmt.Errorf("%w: run %s", journal.ErrNotFound, run)
	}
	if !leased(st, lease) || st.Status != journal.RunRunning || st.Operator {
		return false, journal.ErrLeaseLost
	}
	m := b.meta[run]
	m.leaseEnd = b.clock.Now().Add(d)
	b.seen(st.Flow, m.node)
	return st.CancelAsked, nil
}

// AcquireForOperator implements engine.Backend.
func (b *Backend) AcquireForOperator(ctx context.Context, run workflow.RunID) (journal.Lease, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.runs[run]
	switch {
	case st == nil:
		return journal.Lease{}, fmt.Errorf("%w: run %s", journal.ErrNotFound, run)
	case st.Status == journal.RunCancelled:
		return journal.Lease{}, fmt.Errorf("%w: run %s", journal.ErrRunEnded, run)
	case st.Status == journal.RunRunning:
		return journal.Lease{}, fmt.Errorf("%w: run %s is running", journal.ErrLeaseLost, run)
	case st.Operator && b.meta[run].leaseEnd.After(b.clock.Now()):
		return journal.Lease{}, fmt.Errorf("%w: an operator holds run %s", journal.ErrLeaseLost, run)
	}
	if st.Status == journal.RunDone && st.Key != "" {
		if id, ok := b.keys[keyOf(st.Flow, st.Key)]; ok && id != run {
			return journal.Lease{}, fmt.Errorf("%w: run %s holds key %q now", journal.ErrExists, id, st.Key)
		}
	}
	bg, err := b.store.Begin(ctx, journal.BeginRequest{Run: run, Operator: true, Now: b.clock.Now()})
	if err != nil {
		return journal.Lease{}, err
	}
	b.meta[run].leaseEnd = b.clock.Now().Add(operatorLease)
	if st.Key != "" {
		b.keys[keyOf(st.Flow, st.Key)] = run // a reset of a done run holds its key again
	}
	return bg.Lease, nil
}

// Settle implements engine.Backend.
func (b *Backend) Settle(ctx context.Context, lease journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.runs[s.Run]
	if st == nil {
		return nil, fmt.Errorf("%w: run %s", journal.ErrNotFound, s.Run)
	}
	// The backend stamps the settle's times at the write (6.2): the engine's
	// reading in Settlement.Now never decides the end time.
	s.Now = b.clock.Now()
	if s.Continue != nil { // the next generation's target, judged on the flow row as it is now
		c := *s.Continue
		c.Target, c.ContinueFrom = b.continueTarget(st)
		s.Continue = &c
	}
	cs, err := b.store.Settle(ctx, lease, s)
	if err != nil {
		return nil, err
	}
	m := b.meta[s.Run]
	m.leaseEnd = time.Time{}
	switch {
	case s.Abandon:
	case s.Continue != nil:
	case st.Status == journal.RunWaiting || st.Status == journal.RunQueued:
		b.release(s.Run, true)
	default:
		b.release(s.Run, false)
	}
	return cs, nil
}

// continueTarget is the version the flow row gives a new run with the run's
// id, and the ContinueFrom every live node serving it declares on its body of
// that version (0 when one declares none, or no live node serves it).
func (b *Backend) continueTarget(st *journal.RunState) (target, from int) {
	row := b.flows[st.Flow]
	if row == nil {
		return 0, 0
	}
	target = row.current
	if row.ramp > 0 && rampShare(st.Run) < row.rampPct {
		target = row.ramp
	}
	now := b.clock.Now()
	for _, n := range row.nodes {
		if !row.live(n, now) {
			continue
		}
		for _, v := range n.flow.Versions {
			if v.Version != target {
				continue
			}
			if v.ContinueFrom == 0 {
				return target, 0
			}
			from = max(from, v.ContinueFrom)
		}
	}
	return target, from
}

// reservedKeys are the library's own slots among a run's keys (a schedule's
// SkipIfRunning): no body computes them, so the run keeps them for good.
func reservedKeys(keys []journal.LimitKey) []journal.LimitKey {
	var out []journal.LimitKey
	for _, k := range keys {
		if strings.HasPrefix(k.Key, "~") {
			out = append(out, k)
		}
	}
	return out
}
