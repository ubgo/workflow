package sqlstore

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// Create implements engine.Backend: every run of the call in one
// transaction, so a crash leaves all of them or none.
func (b *Backend) Create(ctx context.Context, runs ...engine.NewRun) ([]engine.Created, error) {
	var out []engine.Created
	err := b.s.inTxKeyed(ctx, func(ctx context.Context, x *sqlTx) error {
		out = make([]engine.Created, 0, len(runs))
		for _, nr := range runs {
			c, err := b.create(ctx, x, nr)
			if err != nil {
				return err
			}
			if err := x.save(); err != nil { // a later run of the call finds this one's key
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

// create makes one run, or finds the run its key names.
func (b *Backend) create(ctx context.Context, x *sqlTx, nr engine.NewRun) (engine.Created, error) {
	if nr.Key != "" {
		c, found, err := b.byKey(x, nr)
		if err != nil || found {
			if err == nil && nr.Parent != nil && !c.Pruned { // a child's start again: the store's rule
				return b.startAgain(ctx, x, c.ID, nr)
			}
			return c, err
		}
	}
	version, err := b.pinFor(x, nr)
	if err != nil {
		return engine.Created{}, err
	}
	now := b.s.clock.now()
	req := journal.BeginRequest{Run: nr.ID, Flow: nr.Flow, Key: nr.Key, Version: version, Input: nr.Input, InputFP: nr.InputFP, Codec: nr.Codec,
		Writer: nr.Writer, KeyHash: nr.KeyHash, Dry: nr.Dry, Label: nr.Label, Labels: nr.Labels, Now: now, Parent: nr.Parent,
		KeepDone: nr.KeepDone, DropSignals: nr.DropSignals, KeepCompensated: nr.KeepCompensated}
	bg, existed, err := b.s.Store.Create(ctx, req)
	if err != nil {
		return engine.Created{}, err
	}
	if !existed {
		if err := b.fill(ctx, x, nr, now); err != nil {
			return engine.Created{}, err
		}
	}
	return engine.Created{ID: nr.ID, Existing: existed, Status: bg.Status}, nil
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
		st.DueAt = nr.DueAt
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
		return b.Deliver(ctx, nr.ID, *nr.Signal)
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
	)
	q := s.sql("SELECT id, status, pruned FROM " + s.name(tblRuns) + " WHERE key_hash = ?" + s.forUpdate())
	err := x.tx.QueryRowContext(x.ctx, q, hashKey(nr.Flow, nr.Key)).Scan(&id, &status, &pruned)
	if errors.Is(err, sql.ErrNoRows) {
		return engine.Created{}, false, nil
	}
	if err != nil {
		return engine.Created{}, false, err
	}
	rid := workflow.RunID(id)
	if pruned == 1 {
		return engine.Created{ID: rid, Existing: true, Pruned: true, Status: journal.RunStatus(status)}, true, nil
	}
	st, err := x.Run(rid)
	if err != nil {
		return engine.Created{}, false, err
	}
	if st == nil {
		return engine.Created{}, false, notFound(rid)
	}
	if !nr.LibraryKey && nr.InputFP != st.StartFP && !bytes.Equal(nr.Input, st.StartInput) {
		return engine.Created{}, true, fmt.Errorf("%w (run %s)", journal.ErrKeyConflict, rid)
	}
	return engine.Created{ID: rid, Existing: true, Status: st.Status}, true, nil
}

// startAgain is a child's create for a parent's call made again.
func (b *Backend) startAgain(ctx context.Context, x *sqlTx, id workflow.RunID, nr engine.NewRun) (engine.Created, error) {
	st := x.runs[id]
	version := nr.Version
	if version == 0 {
		version = st.Pin
	}
	req := journal.BeginRequest{Run: id, Flow: nr.Flow, Key: st.Key, Version: version, Input: st.StartInput, InputFP: st.StartFP, Dry: st.Dry,
		Now: b.s.clock.now(), Parent: nr.Parent, KeepDone: nr.KeepDone, DropSignals: nr.DropSignals, KeepCompensated: nr.KeepCompensated}
	was := st.Attempt
	bg, _, err := b.s.Store.Create(ctx, req)
	if err != nil {
		return engine.Created{}, err
	}
	if st.Attempt != was { // started again: it wins its slots again
		if err := x.release(id, false); err != nil {
			return engine.Created{}, err
		}
	}
	return engine.Created{ID: id, Existing: true, Status: bg.Status}, nil
}

// pinFor is a new run's pin: its own, or the flow row's current version (or
// the ramp's, for the share of runs a ramp takes), read in the same write.
func (b *Backend) pinFor(x *sqlTx, nr engine.NewRun) (int, error) {
	if nr.Version > 0 {
		return nr.Version, nil
	}
	s := x.s
	var cur, ramp, pct int
	q := s.sql("SELECT current_v, ramp, ramp_pct FROM " + s.name(tblFlows) + " WHERE name = ?")
	err := x.tx.QueryRowContext(x.ctx, q, nr.Flow).Scan(&cur, &ramp, &pct)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	if cur == 0 {
		return 0, fmt.Errorf("%w: flow %s has no current version yet: start a worker that serves it, or start the run with its Flow value", journal.ErrMisuse, nr.Flow)
	}
	if ramp > 0 && rampShare(nr.ID) < pct {
		return ramp, nil
	}
	return cur, nil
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
