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
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// createChunk is how many children of one Spawn one transaction writes.
const createChunk = 500

// Create implements engine.Backend: every run of the call in one
// transaction, so a crash leaves all of them or none; except the children of
// a Spawn (every run has a Parent), which are written createChunk to a
// transaction, in index order, so a crash between chunks leaves a prefix the
// repeated Create finds by key and completes (6.2).
func (b *Backend) Create(ctx context.Context, runs ...engine.NewRun) ([]engine.Created, error) {
	size := len(runs)
	if size > createChunk && children(runs) {
		size = createChunk
	}
	out := make([]engine.Created, 0, len(runs))
	for len(runs) > 0 {
		n := min(size, len(runs))
		var part []engine.Created
		err := b.s.inTxKeyed(ctx, func(ctx context.Context, x *sqlTx) error {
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
func children(runs []engine.NewRun) bool {
	for _, nr := range runs {
		if nr.Parent == nil {
			return false
		}
	}
	return true
}

// createIn writes runs in x: each run as it is made, so a later run of the
// call finds its key, and no earlier row again until x saves at its end.
func (b *Backend) createIn(ctx context.Context, x *sqlTx, runs []engine.NewRun) ([]engine.Created, error) {
	if err := x.lockChildren(runs); err != nil {
		return nil, err
	}
	out := make([]engine.Created, 0, len(runs))
	for _, nr := range runs {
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
func (b *Backend) create(ctx context.Context, x *sqlTx, nr engine.NewRun) (engine.Created, error) {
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
	if nr.Parent != nil && (pruned != nil || nr.Refused != nil) { // no run will be made: it needs no version, limits or defaults
		c, err := b.child(ctx, x, journal.BeginRequest{Run: nr.ID, Flow: nr.Flow, Key: nr.Key, Parent: nr.Parent, Refused: nr.Refused, Pruned: pruned})
		if err == nil && pruned != nil {
			c.ID, c.Status, c.Pruned = pruned.Run, pruned.Status, true
		}
		return c, err
	}
	version, nr, err := b.pinFor(x, nr)
	if err != nil {
		return engine.Created{}, err
	}
	if err := x.skipWhenFull(nr.Limits); err != nil {
		return engine.Created{}, err
	}
	now, err := x.now()
	if err != nil {
		return engine.Created{}, err
	}
	req := journal.BeginRequest{Run: nr.ID, Flow: nr.Flow, Key: nr.Key, Version: version, Input: nr.Input, InputFP: nr.InputFP, Codec: nr.Codec,
		Writer: nr.Writer, KeyHash: nr.KeyHash, Dry: nr.Dry, Label: nr.Label, Labels: nr.Labels, Now: now, Parent: nr.Parent,
		KeepDone: nr.KeepDone, DropSignals: nr.DropSignals, KeepCompensated: nr.KeepCompensated}
	bg, existed, err := b.s.Store.Create(ctx, req)
	if err != nil {
		return engine.Created{}, err
	}
	if bg.Unstarted {
		return created(nr.ID, bg), nil
	}
	if !existed {
		if err := b.fill(ctx, x, nr, now); err != nil {
			return engine.Created{}, err
		}
	}
	return engine.Created{ID: nr.ID, Existing: existed, Status: bg.Status, Changes: bg.Changes}, nil
}

// fill sets what a new run keeps beside its journal state: its instance,
// due time, key kind, source, queue and priority, the pauses that cover
// it, the limit keys it names, and a first signal.
func (b *Backend) fill(ctx context.Context, x *sqlTx, nr engine.NewRun, now time.Time) error {
	st, m := x.runs[nr.ID], x.rows[nr.ID]
	if nr.Instance != "" {
		st.FirstInstance, st.Instance = nr.Instance, nr.Instance
	}
	st.DueAt = now
	if nr.DueAt.After(now) {
		st.DueAt, st.TimeoutFrom = nr.DueAt, nr.DueAt // a delayed run's timeout counts from its due time
	}
	m.keepKey, m.library, m.source, m.tick, m.queue, m.priority = nr.KeepKey, nr.LibraryKey, nr.Source, nanos(nr.Tick), nr.Queue, int64(nr.Priority)
	paused, err := x.pausedFor(nr.Flow, nr.Queue)
	if err != nil {
		return err
	}
	m.paused = paused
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
func (b *Backend) byKey(x *sqlTx, nr engine.NewRun) (engine.Created, bool, error) {
	s := x.s
	var (
		id, status string
		pruned     int64
		blob       []byte // of a pruned run only
	)
	q := s.sql("SELECT id, status, pruned, CASE WHEN pruned = 1 THEN state END FROM " + s.name(tblRuns) + " WHERE key_hash = ?" + s.forUpdate())
	err := x.tx.QueryRowContext(x.ctx, q, hashKey(nr.Flow, nr.Key)).Scan(&id, &status, &pruned, &blob)
	if errors.Is(err, sql.ErrNoRows) {
		return engine.Created{}, false, nil
	}
	if err != nil {
		return engine.Created{}, false, err
	}
	rid := workflow.RunID(id)
	if pruned == 1 {
		var p prunedState
		if err := json.Unmarshal(blob, &p); err != nil {
			return engine.Created{}, false, fmt.Errorf("sqlstore: pruned run %s: %w", rid, err)
		}
		if !nr.LibraryKey && nr.InputFP != p.InputFP {
			return engine.Created{}, true, fmt.Errorf("%w (run %s)", journal.ErrKeyConflict, rid)
		}
		return engine.Created{ID: rid, Existing: true, Pruned: true, Status: journal.RunStatus(status)}, true, nil
	}
	st, err := x.Run(rid)
	if err != nil {
		return engine.Created{}, false, err
	}
	if st == nil {
		return engine.Created{}, false, notFound(rid)
	}
	if free, err := b.endOperatorHold(x, st); err != nil || free {
		return engine.Created{}, false, err
	}
	if !nr.LibraryKey && nr.InputFP != st.StartFP && !bytes.Equal(nr.Input, st.StartInput) {
		return engine.Created{}, true, fmt.Errorf("%w (run %s)", journal.ErrKeyConflict, rid)
	}
	return engine.Created{ID: rid, Existing: true, Status: st.Status}, true, nil
}

// childAgain is the create of a child whose key names the run id.
func (b *Backend) childAgain(ctx context.Context, x *sqlTx, id workflow.RunID, nr engine.NewRun) (engine.Created, error) {
	st := x.runs[id]
	version := nr.Version
	if version == 0 {
		version = st.Pin
	}
	was := st.Attempt
	c, err := b.child(ctx, x, journal.BeginRequest{Run: id, Flow: nr.Flow, Key: st.Key, Version: version, Input: st.StartInput, InputFP: st.StartFP, Dry: st.Dry,
		Parent: nr.Parent, KeepDone: nr.KeepDone, DropSignals: nr.DropSignals, KeepCompensated: nr.KeepCompensated, Refused: nr.Refused})
	if err == nil && st.Attempt != was { // started again: it wins its slots again
		err = x.release(id, false)
	}
	return c, err
}

// child hands the start of a child that makes no new run to the journal.
func (b *Backend) child(ctx context.Context, x *sqlTx, req journal.BeginRequest) (c engine.Created, err error) {
	if req.Now, err = x.now(); err != nil {
		return c, err
	}
	bg, _, err := b.s.Store.Create(ctx, req)
	if err != nil {
		return c, err
	}
	return created(req.Run, bg), nil
}

// created is what Create answers of a run that existed, or of a child that is
// not started, which no run stands for.
func created(id workflow.RunID, bg journal.Begun) engine.Created {
	if bg.Unstarted {
		id = ""
	}
	return engine.Created{ID: id, Existing: true, Status: bg.Status, Stopping: bg.Stopping, Unstarted: bg.Unstarted, Changes: bg.Changes}
}

// pinFor is a new run's pin: its own, or the flow row's current version (or
// the ramp's, for the share of runs a ramp takes), read in the same write. A
// run the row pins (Version 0: a Ref start or a schedule tick) also takes
// the defaults the row keeps for that version: the queue and priority when
// the start names none. A start that is not the library's own (not a tick)
// of a version whose limits SkipWhenFull is refused, since only a host with
// the body can judge it, and so is any Version 0 start of a flow with no
// current version (ErrUnsupported; the memory backend's rule).
func (b *Backend) pinFor(x *sqlTx, nr engine.NewRun) (int, engine.NewRun, error) {
	if nr.Version > 0 {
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
	if cur == 0 {
		return 0, nr, fmt.Errorf("%w: flow %s has no current version yet: start a worker that serves it, or start the run with its Flow value", journal.ErrUnsupported, nr.Flow)
	}
	version := cur
	if ramp > 0 && rampShare(nr.ID) < pct {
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
