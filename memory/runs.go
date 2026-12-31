package memory

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Create implements backend.Backend: every run of the call, or none.
func (b *Backend) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]backend.Created, 0, len(runs))
	err := b.allOrNone(len(runs), func() error {
		for _, nr := range runs {
			c, err := b.create(ctx, clone(nr))
			if err != nil {
				return err
			}
			out = append(out, c)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// create makes one run, or finds the run its key names. What the start of a
// child comes to is the journal's decision alone (design 6.2.3).
func (b *Backend) create(ctx context.Context, nr backend.NewRun) (backend.Created, error) {
	var pruned *journal.PrunedChild
	if nr.Key != "" {
		c, done, err := b.byKey(nr)
		switch {
		case err != nil || done && nr.Parent == nil:
			return c, err
		case done && !c.Pruned:
			return b.childAgain(ctx, c.ID, nr)
		case done:
			pruned = &journal.PrunedChild{Run: c.ID, Status: c.Status}
		}
	}
	pin := func() (version int, err error) { // a child asks for it only when its body will run
		if version, err = b.pinFor(nr); err == nil && (nr.Version == 0 || nr.FlowDefaults) {
			nr, err = b.rowDefaults(nr, version)
		}
		return version, err
	}
	version := nr.Version
	if nr.Parent == nil || version > 0 { // the pin of a child that names a version is no question
		var err error
		if version, err = pin(); err != nil {
			return backend.Created{}, err
		}
	}
	if err := b.skipWhenFull(nr.Limits); err != nil {
		return backend.Created{}, err
	}
	now := b.clock.Now()
	req := journal.BeginRequest{Run: nr.ID, Flow: nr.Flow, Key: nr.Key, Version: version, Input: nr.Input, InputFP: nr.InputFP, Codec: nr.Codec,
		Writer: nr.Writer, KeyHash: nr.KeyHash, Dry: nr.Dry, Label: nr.Label, Labels: nr.Labels, Now: now, Parent: nr.Parent,
		KeepDone: nr.KeepDone, DropSignals: nr.DropSignals,
		ParentLease: nr.ParentLease, Refused: nr.Refused, Unfit: nr.Unfit, Pruned: pruned, PinNow: pin}
	bg, existed, err := b.store.Create(ctx, req)
	if err != nil {
		return backend.Created{}, err
	}
	if bg.Unstarted {
		c := created(nr.ID, bg)
		if pruned != nil {
			c.ID, c.Status, c.Pruned = pruned.Run, pruned.Status, true
		}
		return c, nil
	}
	if bg.Stopping && !existed { // a new child waits for the one it replaces: no run was made
		return created("", bg), nil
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
		b.meta[nr.ID] = &meta{seq: b.meta[nr.ID].seq, keepKey: nr.KeepKey, library: nr.LibraryKey, madeBy: nr.MadeBy, source: nr.Source, tick: nr.Tick, queue: nr.Queue,
			priority: nr.Priority, limits: nr.Limits, namedPin: st.Pin, namedGen: st.Generation, reserved: reservedKeys(nr.Limits)}
		if nr.Signal != nil {
			if _, err := b.store.Deliver(ctx, nr.ID, *nr.Signal); err != nil {
				return backend.Created{}, err
			}
		}
	}
	if nr.Key != "" && !existed { // an old run made again leaves the key with the newest
		k := keyOf(nr.Flow, nr.Key)
		if b.undo != nil {
			b.undo.key(b, k)
		}
		b.keys[k] = nr.ID
	}
	return backend.Created{ID: nr.ID, Existing: existed, Status: bg.Status, Changes: clone(bg.Changes)}, nil
}

// childAgain is the create of a child whose key names the run id.
func (b *Backend) childAgain(ctx context.Context, id workflow.RunID, nr backend.NewRun) (backend.Created, error) {
	st := b.runs[id]
	was := st.Attempt
	nr.ID = id // the run that starts: its place in a ramp is its own, never that of the id the engine made for a new one
	bg, _, err := b.store.Create(ctx, journal.BeginRequest{Run: id, Flow: nr.Flow, Key: st.Key, Version: nr.Version, Input: st.StartInput, InputFP: st.StartFP, Dry: st.Dry,
		Now: b.clock.Now(), Parent: nr.Parent, KeepDone: nr.KeepDone, DropSignals: nr.DropSignals,
		ParentLease: nr.ParentLease, LeaseOver: b.leaseOver(id), Refused: nr.Refused, Unfit: nr.Unfit, PinNow: func() (int, error) { return b.pinFor(nr) }})
	if err != nil {
		return backend.Created{}, err
	}
	if st.Attempt != was { // started again: it wins its slots again
		b.release(id, false)
		b.meta[id].leaseEnd = time.Time{}
	}
	return created(id, bg), nil
}

// created is what Create answers of a run that existed, or of a child that is
// not started, which no run stands for.
func created(id workflow.RunID, bg journal.Begun) backend.Created {
	if bg.Unstarted {
		id = ""
	}
	return backend.Created{ID: id, Existing: id != "" || bg.Unstarted, Status: bg.Status, Stopping: bg.Stopping, Unstarted: bg.Unstarted, Changes: clone(bg.Changes)}
}

// pinFor is a new run's pin: its own, or the flow row's current version (or
// the ramp's, for the share of runs a ramp takes).
func (b *Backend) pinFor(nr backend.NewRun) (int, error) {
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
// a schedule tick), or by a Ref that names a version, the defaults the row keeps for the version it is pinned
// to: the default queue and priority when the start names none. A Ref start
// of a version whose limits SkipWhenFull is refused, since only a host with
// the body can judge it; a library start (a tick) queues and is admitted at
// its first claim.
func (b *Backend) rowDefaults(nr backend.NewRun, version int) (backend.NewRun, error) {
	f := b.flows[nr.Flow]
	if f == nil { // no worker has served the flow: a Ref may name a version all the same
		return nr, nil
	}
	d := f.defaults[version]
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

// Get implements backend.Backend.
func (b *Backend) Get(_ context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	id := ref.ID
	if id == "" {
		var ok bool
		if id, ok = b.holder(ref.Flow, ref.Key); !ok { // free: the last run it named
			id, ok = b.keys[keyOf(ref.Flow, ref.Key)]
		}
		if !ok {
			return backend.RunRow{}, fmt.Errorf("%w: run %s", journal.ErrNotFound, ref)
		}
	}
	if st := b.runs[id]; st != nil && (ref.Flow == "" || st.Flow == ref.Flow) {
		return b.row(st), nil
	}
	if p, ok := b.pruned[id]; ok && (ref.Flow == "" || p.flow == ref.Flow) {
		return backend.RunRow{ID: id, Flow: p.flow, Key: p.key, InputFP: p.inputFP, Status: p.status}, nil
	}
	return backend.RunRow{}, fmt.Errorf("%w: run %s", journal.ErrNotFound, ref)
}

// Resume implements backend.Backend.
func (b *Backend) Resume(ctx context.Context, id workflow.RunID) (cs []journal.Change, err error) {
	err = b.locked(func() error { cs, err = b.store.Resume(ctx, id, b.clock.Now()); return err })
	return clone(cs), err
}

// Cancel implements backend.Backend.
func (b *Backend) Cancel(ctx context.Context, id workflow.RunID) (cs []journal.Change, err error) {
	err = b.locked(func() error { cs, err = b.store.Cancel(ctx, id, b.clock.Now(), b.leaseOver(id)); return err })
	return clone(cs), err
}

// Settle implements backend.Backend.
func (b *Backend) Settle(ctx context.Context, lease journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.fence(s.Run, lease); err != nil {
		return nil, err
	}
	st := b.runs[s.Run]
	s = clone(s)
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
	b.meta[s.Run].leaseEnd = time.Time{}
	if !s.Abandon && s.Continue == nil && !st.Status.Stopped() { // a stopped run's slots are gone (update)
		b.release(s.Run, true)
	}
	return clone(cs), nil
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
