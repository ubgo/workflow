package sqlstore

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// How a run is created:
//
//  1. Its key is looked up. A run that holds the key is the answer of the call,
//     and for a child the journal decides whether it starts again.
//  2. The flow's row gives it a version, and the queue it lacks.
//  3. Its limits are asked when they say SkipWhenFull, and the pauses are read.
//  4. The journal makes the run, and fill sets what only a backend keeps of it.

// createChunk is how many children of one Spawn one transaction writes.
const createChunk = 500

// Create implements backend.Backend. A call's runs are written in one
// transaction, all of them or none. The children of a Spawn are the exception: 500
// to a transaction, in their order, so after a crash in between the
// repeated call finds the first ones by key and makes the rest.
func (b *Backend) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	size := len(runs)
	if size > createChunk && children(runs) {
		size = createChunk
	}
	out := make([]backend.Created, 0, len(runs))
	for len(runs) > 0 {
		n := min(size, len(runs))
		var part []backend.Created
		err := b.s.inTxKeyed(ctx, func(x *sqlTx) error {
			x.peekDown()
			var err error
			part, err = b.createIn(x, runs[:n])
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

// createIn makes the runs in x. Each is written as it is made, so a later one of
// the same call finds its key.
func (b *Backend) createIn(x *sqlTx, runs []backend.NewRun) ([]backend.Created, error) {
	if err := x.lockStartPauses(runs); err != nil {
		return nil, err
	}
	if err := x.lockChildren(runs); err != nil {
		return nil, err
	}
	if err := x.lockSkipped(runs); err != nil {
		return nil, err
	}
	out := make([]backend.Created, 0, len(runs))
	for _, nr := range runs {
		x.upTo(nr.Parent)
		from := len(x.order)
		c, err := b.create(x, nr)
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

// create makes one run, or finds the run its key names: ErrKeyConflict when that
// one has another input. What the start of a child comes to is the journal's
// decision alone, which hears here that the start is refused or that the key's
// run was pruned.
func (b *Backend) create(x *sqlTx, nr backend.NewRun) (backend.Created, error) {
	var pruned *journal.PrunedChild
	if nr.Key != "" {
		c, found, err := b.byKey(x, nr)
		switch {
		case err != nil || found && nr.Parent == nil:
			return c, err
		case found && !c.Pruned:
			return b.childAgain(x, c.ID, nr)
		case found:
			pruned = &journal.PrunedChild{Run: c.ID, Status: c.Status}
		}
	}
	p := pinned{version: nr.Version, run: nr}
	pinNow := func() (_ int, err error) { // a child asks for it only when its body will run
		p, err = x.pinFor(nr)
		return p.version, err
	}
	if nr.Parent == nil || nr.Version > 0 { // the pin of a child that names a version is no question
		if _, err := pinNow(); err != nil {
			return backend.Created{}, err
		}
	}
	if err := x.skipWhenFull(nr.Limits); err != nil {
		return backend.Created{}, err
	}
	if err := x.openStart(p.run); err != nil {
		return backend.Created{}, err
	}
	now, err := x.now()
	if err != nil {
		return backend.Created{}, err
	}
	req := beginRequest(nr)
	req.Version, req.PinNow = p.version, pinNow
	req.Now, req.Pruned = now, pruned
	bg, existed, err := b.s.rules.Create(x.ctx, req)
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
		if err := b.fill(x, p.run, now); err != nil {
			return backend.Created{}, err
		}
	}
	return backend.Created{ID: nr.ID, Existing: existed, Status: bg.Status, Changes: bg.Changes}, nil
}

// beginRequest is what the journal needs of a new run, but its version and what
// the transaction knows.
func beginRequest(nr backend.NewRun) journal.BeginRequest {
	return journal.BeginRequest{
		Run:         nr.ID,
		Flow:        nr.Flow,
		Key:         nr.Key,
		Input:       nr.Input,
		InputFP:     nr.InputFP,
		Codec:       nr.Codec,
		Writer:      nr.Writer,
		KeyHash:     nr.KeyHash,
		Dry:         nr.Dry,
		Label:       nr.Label,
		Labels:      nr.Labels,
		Parent:      nr.Parent,
		KeepDone:    nr.KeepDone,
		DropSignals: nr.DropSignals,
		ParentLease: nr.ParentLease,
		Refused:     nr.Refused,
		Unfit:       nr.Unfit,
		UndoOf:      nr.UndoOf,
	}
}

// fill sets what a new run keeps beside its journal state: when it is due, what
// its key means, where it came from, its queue and priority, whether a pause
// covers it and which limits it names. Then it delivers its first signal.
func (b *Backend) fill(x *sqlTx, nr backend.NewRun, now time.Time) error {
	st, m := x.runs[nr.ID], x.rows[nr.ID]
	if nr.Instance != "" {
		st.FirstInstance, st.Instance = nr.Instance, nr.Instance
	}
	st.DueAt = now
	if nr.DueAt.After(now) {
		st.DueAt, st.TimeoutFrom = nr.DueAt, nr.DueAt // a delayed run's timeout counts from its due time
	}
	m.keepKey = nr.KeepKey
	m.library = nr.LibraryKey
	m.madeBy = string(nr.MadeBy)
	m.source = nr.Source
	m.tick = nanos(nr.Tick)
	m.queue = nr.Queue
	m.priority = int64(nr.Priority)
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
		_, err := b.Deliver(x.ctx, nr.ID, *nr.Signal)
		return err
	}
	return nil
}

// byKey finds and locks the run that holds the start's key. found is false when
// none does: the last one ended and did not keep it. A pruned run that keeps its
// key is found too (Pruned). ErrKeyConflict says that the run has another input.
func (b *Backend) byKey(x *sqlTx, nr backend.NewRun) (backend.Created, bool, error) {
	var (
		id, status string
		pruned     int64
		blob       []byte // of a pruned run only
		nums       dbx.Numbers
	)
	q := `SELECT id, status, pruned, CASE WHEN pruned = 1 THEN state END
		FROM {runs}
		WHERE key_hash = ?` + x.forUpdate()
	err := x.queryRow(q, hashKey(nr.Flow, nr.Key)).Scan(&id, &status, nums.Into("pruned", &pruned), &blob)
	if errors.Is(err, sql.ErrNoRows) {
		return backend.Created{}, false, nil
	}
	if err != nil {
		return backend.Created{}, false, err
	}
	rid := workflow.RunID(id)
	if err := nums.Take(); err != nil {
		return backend.Created{}, false, &unreadableError{run: rid, err: err}
	}
	if pruned == 1 {
		var p prunedState
		if err := json.Unmarshal(blob, &p); err != nil {
			return backend.Created{}, false, &unreadableError{run: rid, err: fmt.Errorf("pruned: %w", err)}
		}
		if !nr.LibraryKey && nr.InputFP != p.InputFP {
			return backend.Created{}, true, fmt.Errorf("%w (run %s)", journal.ErrKeyConflict, rid)
		}
		return backend.Created{ID: rid, Existing: true, Pruned: true, Status: journal.RunStatus(status)}, true, nil
	}
	x.locks.locked[rid] = true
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

// childAgain is the create of a child whose key names the run id, which is there:
// the journal starts it again, or answers how it stands.
func (b *Backend) childAgain(x *sqlTx, id workflow.RunID, nr backend.NewRun) (backend.Created, error) {
	st := x.runs[id]
	nr.ID = id // its place in a ramp is its own, never that of the id the engine made for a new run
	now, err := x.now()
	if err != nil {
		return backend.Created{}, err
	}
	was := st.Attempt
	bg, _, err := b.s.rules.Create(x.ctx, journal.BeginRequest{
		Run:         id,
		Flow:        nr.Flow,
		Key:         st.Key,
		Version:     nr.Version,
		Input:       st.StartInput,
		InputFP:     st.StartFP,
		Dry:         st.Dry,
		Now:         now,
		Parent:      nr.Parent,
		KeepDone:    nr.KeepDone,
		DropSignals: nr.DropSignals,
		ParentLease: nr.ParentLease,
		LeaseOver:   x.leaseOver(id, now),
		Refused:     nr.Refused,
		Unfit:       nr.Unfit,
		PinNow: func() (int, error) {
			p, err := x.pinFor(nr)
			return p.version, err
		},
	})
	if err != nil {
		return backend.Created{}, err
	}
	if st.Attempt != was { // started again: it wins its slots again, and no end of a dead family holds it down
		x.rows[id].deadAt = 0
		if err := x.releaseAll(id); err != nil {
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
	return backend.Created{
		ID:        id,
		Existing:  id != "" || bg.Unstarted,
		Status:    bg.Status,
		Stopping:  bg.Stopping,
		Unstarted: bg.Unstarted,
		Changes:   bg.Changes,
	}
}

// lockStartPauses takes the pause locks of the runs a write is about to make, for one
// that locks a row before it makes the first: a parent's, or that of a limit key. For
// the others openStart takes them, in a statement that also reads the time. The queue ""
// is the default one, which can be paused like any other.
func (x *sqlTx) lockStartPauses(runs []backend.NewRun) error {
	early := len(runs) > 1
	var targets []string
	for _, nr := range runs {
		early = early || nr.Parent != nil || slices.ContainsFunc(nr.Limits, func(k journal.LimitKey) bool { return k.SkipWhenFull })
		targets = append(targets, flowPause(nr.Flow), queuePause(nr.Queue))
	}
	if !early || !x.s.pg() {
		return nil
	}
	for _, nr := range runs {
		if nr.Queue != "" || nr.Version > 0 && !nr.FlowDefaults {
			continue
		}
		p, err := x.pinFor(nr) // the flow's row may name the queue
		if errors.Is(err, journal.ErrUnsupported) {
			continue // create says so, if it needs the pin
		}
		if err != nil {
			return err
		}
		targets = append(targets, queuePause(p.run.Queue))
	}
	return x.lockPausesShared(targets...)
}

// openStart reads what the start of a root run needs, on Postgres in two
// statements in place of four: the pause locks with the database's time, then the
// pauses with whether the id is taken. They cannot be one: a statement sees what
// was committed when it began, so one that waited for the lock would not see the
// pause it waited for.
func (x *sqlTx) openStart(nr backend.NewRun) error {
	s := x.s
	if !s.pg() || nr.Parent != nil {
		return nil
	}
	flow, queue := flowPause(nr.Flow), queuePause(nr.Queue)
	if x.at.IsZero() && s.clock.fixed == nil && len(x.pausesHeld) == 0 {
		var us, n int64
		q := "SELECT o.us, l.n FROM (" + s.clock.query + " AS us) o, (" + sharedPausesSQL(2) + ") l(n)"
		if err := x.queryRow(q, x.pauseLock(flow), x.pauseLock(queue)).Scan(&us, &n); err != nil {
			return fmt.Errorf("sqlstore: read the database clock: %w", err)
		}
		x.at = time.UnixMicro(us).UTC()
		x.holdPauses(flow, queue)
	}
	if err := x.lockPausesShared(flow, queue); err != nil {
		return err
	}
	var paused, taken bool
	q := `SELECT EXISTS (SELECT 1 FROM {pauses} WHERE ` + pausesOf + `),
			EXISTS (SELECT 1 FROM {runs} WHERE id = ?)`
	if err := x.queryRow(q, nr.Flow, nr.Queue, string(nr.ID)).Scan(&paused, &taken); err != nil {
		return err
	}
	x.start = &startRead{run: nr.ID, paused: paused, free: !taken}
	return nil
}

// startRead is what openStart read for the run a start is about to make.
type startRead struct {
	run          journal.RunID
	paused, free bool
}
