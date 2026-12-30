package sqlstore

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// createChunk is how many children of one Spawn one transaction writes.
const createChunk = 500

// Create implements backend.Backend: every run of the call in one
// transaction, so a crash leaves all of them or none; except the children of
// a Spawn (every run has a Parent), which are written createChunk to a
// transaction, in index order, so a crash between chunks leaves a prefix the
// repeated Create finds by key and completes.
func (b *Backend) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	size := len(runs)
	if size > createChunk && children(runs) {
		size = createChunk
	}
	out := make([]backend.Created, 0, len(runs))
	for len(runs) > 0 {
		n := min(size, len(runs))
		var part []backend.Created
		err := b.s.inTxKeyed(ctx, func(ctx context.Context, x *sqlTx) error {
			x.peekDown()
			var err error
			part, err = b.createIn(ctx, x, runs[:n])
			return err
		})
		if err != nil {
			return nil, err
		}
		out, runs = append(out, part...), runs[n:]
	}
	return out, nil
}

// children reports whether every run is a child (a Spawn's).
func children(runs []backend.NewRun) bool {
	for _, nr := range runs {
		if nr.Parent == nil {
			return false
		}
	}
	return true
}

// createIn writes runs in x: each run as it is made, so a later run of the
// call finds its key, and no earlier row again until x saves at its end.
func (b *Backend) createIn(ctx context.Context, x *sqlTx, runs []backend.NewRun) ([]backend.Created, error) {
	if err := x.lockChildren(runs); err != nil {
		return nil, err
	}
	out := make([]backend.Created, 0, len(runs))
	for _, nr := range runs {
		x.upTo(nr.Parent)
		from := len(x.order)
		c, err := b.create(ctx, x, nr)
		if err != nil {
			return nil, err
		}
		if err := x.saveFrom(from); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, nil
}

// create makes one run, or finds the run its key names. What the start of a
// child comes to is the journal's decision alone (design 6.2.3): this hands it
// what it knows, that the start is refused and that the key's run was pruned.
func (b *Backend) create(ctx context.Context, x *sqlTx, nr backend.NewRun) (backend.Created, error) {
	var pruned *journal.PrunedChild
	if nr.Key != "" {
		c, found, err := b.byKey(x, nr)
		switch {
		case err != nil || found && nr.Parent == nil:
			return c, err
		case found && !c.Pruned:
			return b.childAgain(ctx, x, c.ID, nr)
		case found:
			pruned = &journal.PrunedChild{Run: c.ID, Status: c.Status}
		}
	}
	version := nr.Version
	pin := func() (_ int, err error) { // a child asks for it only when its body will run
		version, nr, err = b.pinFor(x, nr)
		return version, err
	}
	if nr.Parent == nil || version > 0 { // the pin of a child that names a version is no question
		if _, err := pin(); err != nil {
			return backend.Created{}, err
		}
	}
	if err := x.skipWhenFull(nr.Limits); err != nil {
		return backend.Created{}, err
	}
	if err := x.openStart(nr); err != nil {
		return backend.Created{}, err
	}
	now, err := x.now()
	if err != nil {
		return backend.Created{}, err
	}
	req := journal.BeginRequest{Run: nr.ID, Flow: nr.Flow, Key: nr.Key, Version: version, Input: nr.Input, InputFP: nr.InputFP, Codec: nr.Codec,
		Writer: nr.Writer, KeyHash: nr.KeyHash, Dry: nr.Dry, Label: nr.Label, Labels: nr.Labels, Now: now, Parent: nr.Parent,
		KeepDone: nr.KeepDone, DropSignals: nr.DropSignals,
		ParentLease: nr.ParentLease, Refused: nr.Refused, Unfit: nr.Unfit, Pruned: pruned, PinNow: pin}
	bg, existed, err := b.s.Store.Create(ctx, req)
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
		if err := b.fill(ctx, x, nr, now); err != nil {
			return backend.Created{}, err
		}
	}
	return backend.Created{ID: nr.ID, Existing: existed, Status: bg.Status, Changes: bg.Changes}, nil
}

// fill sets what a new run keeps beside its journal state: its instance,
// due time, key kind, source, queue and priority, the pauses that cover
// it, the limit keys it names, and a first signal.
func (b *Backend) fill(ctx context.Context, x *sqlTx, nr backend.NewRun, now time.Time) error {
	st, m := x.runs[nr.ID], x.rows[nr.ID]
	if nr.Instance != "" {
		st.FirstInstance, st.Instance = nr.Instance, nr.Instance
	}
	st.DueAt = now
	if nr.DueAt.After(now) {
		st.DueAt, st.TimeoutFrom = nr.DueAt, nr.DueAt // a delayed run's timeout counts from its due time
	}
	m.keepKey, m.library, m.madeBy, m.source, m.tick, m.queue, m.priority = nr.KeepKey, nr.LibraryKey, string(nr.MadeBy), nr.Source, nanos(nr.Tick), nr.Queue, int64(nr.Priority)
	if o := x.start; o != nil && o.run == nr.ID {
		m.paused, x.start = o.paused, nil // the run is there now
	} else {
		paused, err := x.pausedFor(nr.Flow, nr.Queue)
		if err != nil {
			return err
		}
		m.paused = paused
	}
	if err := x.nameLimits(nr.ID, nr.Limits); err != nil {
		return err
	}
	if nr.Signal != nil {
		_, err := b.Deliver(ctx, nr.ID, *nr.Signal)
		return err
	}
	return nil
}

// byKey finds the run a key names: found is true when the key names one
// that still holds it (or a pruned kept key), which the create returns.
// A key no run holds is free: its last run ended and kept nothing.
func (b *Backend) byKey(x *sqlTx, nr backend.NewRun) (backend.Created, bool, error) {
	s := x.s
	var (
		id, status string
		pruned     int64
		blob       []byte // of a pruned run only
	)
	q := s.sql("SELECT id, status, pruned, CASE WHEN pruned = 1 THEN state END FROM " + s.name(tblRuns) + " WHERE key_hash = ?" + s.forUpdate())
	err := x.tx.QueryRowContext(x.ctx, q, hashKey(nr.Flow, nr.Key)).Scan(&id, &status, &pruned, &blob)
	if errors.Is(err, sql.ErrNoRows) {
		return backend.Created{}, false, nil
	}
	if err != nil {
		return backend.Created{}, false, err
	}
	rid := workflow.RunID(id)
	if pruned == 1 {
		var p prunedState
		if err := json.Unmarshal(blob, &p); err != nil {
			return backend.Created{}, false, fmt.Errorf("sqlstore: pruned run %s: %w", rid, err)
		}
		if !nr.LibraryKey && nr.InputFP != p.InputFP {
			return backend.Created{}, true, fmt.Errorf("%w (run %s)", journal.ErrKeyConflict, rid)
		}
		return backend.Created{ID: rid, Existing: true, Pruned: true, Status: journal.RunStatus(status)}, true, nil
	}
	x.locked[rid] = true
	st, err := x.Run(rid)
	if err != nil {
		return backend.Created{}, false, err
	}
	if st == nil {
		return backend.Created{}, false, notFound(rid)
	}
	if free, err := b.endOperatorHold(x, st); err != nil || free {
		return backend.Created{}, false, err
	}
	if !nr.LibraryKey && nr.InputFP != st.StartFP && !bytes.Equal(nr.Input, st.StartInput) {
		return backend.Created{}, true, fmt.Errorf("%w (run %s)", journal.ErrKeyConflict, rid)
	}
	return backend.Created{ID: rid, Existing: true, Status: st.Status}, true, nil
}

// childAgain is the create of a child whose key names the run id.
func (b *Backend) childAgain(ctx context.Context, x *sqlTx, id workflow.RunID, nr backend.NewRun) (backend.Created, error) {
	st := x.runs[id]
	nr.ID = id // its place in a ramp is its own, never that of the id the engine made for a new run
	now, err := x.now()
	if err != nil {
		return backend.Created{}, err
	}
	was := st.Attempt
	bg, _, err := b.s.Store.Create(ctx, journal.BeginRequest{Run: id, Flow: nr.Flow, Key: st.Key, Version: nr.Version, Input: st.StartInput, InputFP: st.StartFP, Dry: st.Dry,
		Now: now, Parent: nr.Parent, KeepDone: nr.KeepDone, DropSignals: nr.DropSignals,
		ParentLease: nr.ParentLease, LeaseOver: x.leaseOver(id, now), Refused: nr.Refused, Unfit: nr.Unfit,
		PinNow: func() (int, error) { v, _, err := b.pinFor(x, nr); return v, err }})
	if err != nil {
		return backend.Created{}, err
	}
	if st.Attempt != was { // started again: it wins its slots again
		if err := x.release(id, false); err != nil {
			return backend.Created{}, err
		}
	}
	return created(id, bg), nil
}

// created is what Create answers of a run that existed, or of a child that is
// not started, which no run stands for.
func created(id workflow.RunID, bg journal.Begun) backend.Created {
	if bg.Unstarted {
		id = ""
	}
	return backend.Created{ID: id, Existing: id != "" || bg.Unstarted, Status: bg.Status, Stopping: bg.Stopping, Unstarted: bg.Unstarted, Changes: bg.Changes}
}

// pinFor is a new run's pin: its own, or the flow row's current version (or
// the ramp's, for the share of runs a ramp takes), read in the same write. A
// run the row pins (Version 0: a Ref start or a schedule tick), and one a Ref
// that names a version makes (FlowDefaults), also takes
// the defaults the row keeps for that version: the queue and priority when
// the start names none. A start that is not the library's own (not a tick)
// of a version whose limits SkipWhenFull is refused, since only a host with
// the body can judge it, and so is any Version 0 start of a flow with no
// current version (ErrUnsupported; the memory backend's rule).
func (b *Backend) pinFor(x *sqlTx, nr backend.NewRun) (int, backend.NewRun, error) {
	if nr.Version > 0 && !nr.FlowDefaults {
		return nr.Version, nr, nil
	}
	s := x.s
	var (
		cur, ramp, pct int
		defaults       sql.NullString
	)
	q := s.sql("SELECT current_v, ramp, ramp_pct, defaults FROM " + s.name(tblFlows) + " WHERE name = ?")
	err := x.tx.QueryRowContext(x.ctx, q, nr.Flow).Scan(&cur, &ramp, &pct, &defaults)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, nr, err
	}
	if cur == 0 && nr.Version == 0 {
		return 0, nr, fmt.Errorf("%w: flow %s has no current version yet: start a worker that serves it, or start the run with its Flow value", journal.ErrUnsupported, nr.Flow)
	}
	version := cur
	switch {
	case nr.Version > 0:
		version = nr.Version
	case ramp > 0 && rampShare(nr.ID) < pct:
		version = ramp
	}
	var ds map[int]keptVersion
	if defaults.Valid && defaults.String != "" {
		if err := json.Unmarshal([]byte(defaults.String), &ds); err != nil {
			return 0, nr, fmt.Errorf("sqlstore: flow %s defaults: %w", nr.Flow, err)
		}
	}
	d := ds[version]
	if d.SkipWhenFull && !nr.LibraryKey {
		return 0, nr, fmt.Errorf("%w: flow %s limits its starts with SkipWhenFull, which a start without its body cannot judge: start it with its Flow value", journal.ErrUnsupported, nr.Flow)
	}
	if nr.Queue == "" {
		nr.Queue = d.Queue
	}
	if nr.Priority == 0 {
		nr.Priority = d.Priority
	}
	return version, nr, nil
}

// rampShare is a run's place, 0 to 99, in a ramp: from its id, so the same
// run always lands on the same side (the memory backend's rule).
func rampShare(id workflow.RunID) int {
	h := uint32(2166136261)
	for i := 0; i < len(id); i++ {
		h = (h ^ uint32(id[i])) * 16777619
	}
	return int(h % 100)
}
