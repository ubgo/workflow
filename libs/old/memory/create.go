package memory

import (
	"context"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Create implements backend.Backend: it makes every run of the call, or, when
// one is refused, none. A key that a run holds already answers that run
// (Created.Existing), or ErrKeyConflict when it was started with another
// input. A run that names no version, of a flow that no worker has served yet,
// is ErrUnsupported; a full limit with SkipWhenFull is workflow.ErrSkipped.
func (b *Backend) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]backend.Created, 0, len(runs))
	// one run is judged before its first change, but for a signal that it begins with
	keeps := len(runs) > 1 || len(runs) == 1 && runs[0].Signal != nil
	err := b.allOrNone(keeps, func() error {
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
// child comes to is the journal's decision alone.
func (b *Backend) create(ctx context.Context, nr backend.NewRun) (backend.Created, error) {
	found, pruned, err := b.existing(ctx, nr)
	if err != nil {
		return backend.Created{}, err
	}
	if found != nil {
		return *found, nil
	}
	pinned := nr
	if nr.Parent == nil || nr.Version > 0 { // the pin of a child that names a version is no question
		if pinned, err = b.pin(nr); err != nil {
			return backend.Created{}, err
		}
	}
	if err := b.skipWhenFull(nr.Limits); err != nil {
		return backend.Created{}, err
	}
	now := b.clock.Now()
	req := beginOf(pinned, now)
	req.Pruned = pruned
	req.PinNow = func() (int, error) { // a child asks for it only when its body will run
		var err error
		pinned, err = b.pin(nr)
		return pinned.Version, err
	}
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
	if !existed {
		if err := b.insert(ctx, pinned, now); err != nil {
			return backend.Created{}, err
		}
		b.saveSkipMax(nr.Limits)
		b.nameRun(nr) // an old run made again leaves the key with the newest
	}
	return backend.Created{ID: nr.ID, Existing: existed, Status: bg.Status, Changes: clone(bg.Changes)}, nil
}

// existing looks for the run a new run's key names. found is the answer of the
// create when there is one: the run as it is, or a child started again. pruned
// is a child whose run is gone, which the journal judges. Both are nil when the
// key is free, and when there is none.
func (b *Backend) existing(ctx context.Context, nr backend.NewRun) (found *backend.Created, pruned *journal.PrunedChild, err error) {
	if nr.Key == "" {
		return nil, nil, nil
	}
	c, done, err := b.byKey(nr)
	switch {
	case err != nil || !done:
		return nil, nil, err
	case nr.Parent == nil:
		return &c, nil, nil
	case c.Pruned:
		return nil, &journal.PrunedChild{Run: c.ID, Status: c.Status}, nil
	}
	if c, err = b.childAgain(ctx, c.ID, nr); err != nil {
		return nil, nil, err
	}
	return &c, nil, nil
}

// beginOf is what the journal is told of a new run.
func beginOf(nr backend.NewRun, now time.Time) journal.BeginRequest {
	return journal.BeginRequest{
		Run:         nr.ID,
		Flow:        nr.Flow,
		Key:         nr.Key,
		Version:     nr.Version,
		Input:       nr.Input,
		InputFP:     nr.InputFP,
		Codec:       nr.Codec,
		Writer:      nr.Writer,
		KeyHash:     nr.KeyHash,
		Dry:         nr.Dry,
		Label:       nr.Label,
		Labels:      nr.Labels,
		Now:         now,
		Parent:      nr.Parent,
		KeepDone:    nr.KeepDone,
		DropSignals: nr.DropSignals,
		ParentLease: nr.ParentLease,
		Refused:     nr.Refused,
		Unfit:       nr.Unfit,
		UndoOf:      nr.UndoOf,
	}
}

// insert completes a run the journal has just made: its instance, its due time,
// the row beside its state and its first signal. nr is pinned (pin).
func (b *Backend) insert(ctx context.Context, nr backend.NewRun, now time.Time) error {
	st := b.runs[nr.ID]
	if nr.Instance != "" {
		st.FirstInstance, st.Instance = nr.Instance, nr.Instance
	}
	st.DueAt = now
	if nr.DueAt.After(now) {
		st.DueAt, st.TimeoutFrom = nr.DueAt, nr.DueAt // a delayed run's timeout counts from its due time
	}
	b.meta[nr.ID] = &meta{
		seq:      b.meta[nr.ID].seq,
		keepKey:  nr.KeepKey,
		library:  nr.LibraryKey,
		madeBy:   nr.MadeBy,
		source:   nr.Source,
		tick:     nr.Tick,
		queue:    nr.Queue,
		priority: nr.Priority,
		limits:   nr.Limits,
		namedPin: st.Pin,
		namedGen: st.Generation,
		reserved: reservedKeys(nr.Limits),
	}
	if nr.Signal == nil {
		return nil
	}
	_, err := b.store.Deliver(ctx, nr.ID, *nr.Signal)
	return err
}

// nameRun makes the key of a new run name it, when it has one.
func (b *Backend) nameRun(nr backend.NewRun) {
	b.nameKey(nr.Flow, nr.Key, nr.ID)
}

// nameKey lets a key name a run; "" is no key.
func (b *Backend) nameKey(flow, key string, id workflow.RunID) {
	if key == "" {
		return
	}
	k := keyOf(flow, key)
	if b.undo != nil {
		b.undo.key(b, k)
	}
	b.keys[k] = id
}

// childAgain is the create of a child whose key names the run id.
func (b *Backend) childAgain(ctx context.Context, id workflow.RunID, nr backend.NewRun) (backend.Created, error) {
	st := b.runs[id]
	was := st.Attempt
	nr.ID = id // the run that starts: its place in a ramp is its own, never that of the id the engine made for a new one
	bg, _, err := b.store.Create(ctx, journal.BeginRequest{
		Run:         id,
		Flow:        nr.Flow,
		Key:         st.Key,
		Version:     nr.Version,
		Input:       st.StartInput,
		InputFP:     st.StartFP,
		Dry:         st.Dry,
		Now:         b.clock.Now(),
		Parent:      nr.Parent,
		KeepDone:    nr.KeepDone,
		DropSignals: nr.DropSignals,
		ParentLease: nr.ParentLease,
		LeaseOver:   b.leaseOver(id),
		Refused:     nr.Refused,
		Unfit:       nr.Unfit,
		PinNow:      func() (int, error) { return b.pinFor(nr) },
	})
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
	return backend.Created{
		ID:        id,
		Existing:  id != "" || bg.Unstarted,
		Status:    bg.Status,
		Stopping:  bg.Stopping,
		Unstarted: bg.Unstarted,
		Changes:   clone(bg.Changes),
	}
}

// pin gives a new run its version, and the defaults the flow row keeps for that
// version when the row chose it or the start asks for them (FlowDefaults). It
// answers the run so completed and changes nothing.
func (b *Backend) pin(nr backend.NewRun) (backend.NewRun, error) {
	version, err := b.pinFor(nr)
	if err == nil && (nr.Version == 0 || nr.FlowDefaults) {
		nr, err = b.rowDefaults(nr, version)
	}
	nr.Version = version
	return nr, err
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
	return f.versionFor(nr.ID), nil
}

// rowDefaults gives a run pinned by the flow row (Version 0: a Ref start or a
// schedule tick), or by a Ref that names a version, the defaults the row keeps
// for the version it is pinned to: the queue, where the start names none. A Ref
// start of a version whose limits SkipWhenFull is refused, since only a host with
// the body can judge it; a library start (a tick) queues and is admitted at its
// first claim.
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
	return nr, nil
}

// reservedKeys are the library's own slots among a run's keys (a schedule's
// SkipIfRunning): no body computes them, so the run keeps them for good.
func reservedKeys(keys []journal.LimitKey) []journal.LimitKey {
	var out []journal.LimitKey
	for _, k := range keys {
		if backend.ReservedLimit(k.Key) {
			out = append(out, k)
		}
	}
	return out
}
