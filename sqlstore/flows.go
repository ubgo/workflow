package sqlstore

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// flowRow is a flow's row as a transaction reads and writes it.
type flowRow struct {
	name       string
	mode       backend.VersionMode
	current    int
	ramp       int
	rampPct    int
	rev        int64
	liveWithin time.Duration
	defaults   map[int]keptVersion
	log        []backend.VersionChange
	created    bool
}

// unreadableFlowError is a flow's row whose JSON does not decode, or with a number column
// that holds none, as unreadableError is for a run. A claim leaves the flow out; a call
// about the flow fails with it.
type unreadableFlowError struct {
	flow string
	err  error
}

func (e *unreadableFlowError) Error() string {
	return "sqlstore: flow " + e.flow + " cannot be read: " + e.err.Error()
}

func (e *unreadableFlowError) Unwrap() error { return e.err }

// As makes it a *backend.DamagedError, as unreadableError.As does.
func (e *unreadableFlowError) As(target any) bool {
	t, ok := target.(**backend.DamagedError)
	if ok {
		*t = &backend.DamagedError{Names: []string{e.flow}, Err: e}
	}
	return ok
}

// flowNumbers scans the number columns of a flow's row, and keeps what is wrong with
// them (dbx.Numbers).
type flowNumbers struct {
	current, ramp, rampPct int64
	nums                   dbx.Numbers
}

func (n *flowNumbers) targets() (current, ramp, rampPct any) {
	return n.nums.Into("current_v", &n.current), n.nums.Into("ramp", &n.ramp), n.nums.Into("ramp_pct", &n.rampPct)
}

// set is what the row of flow says of its versions; an unreadableFlowError when a number
// column of it holds none.
func (n *flowNumbers) set(flow string) (backend.FlowVersions, error) {
	if err := n.nums.Take(); err != nil {
		return backend.FlowVersions{}, &unreadableFlowError{flow: flow, err: err}
	}
	return backend.FlowVersions{Current: int(n.current), Ramp: int(n.ramp), RampPct: int(n.rampPct)}, nil
}

// keptVersion is a version's defaults as the flow row keeps them, and when the
// worker that gave them started.
type keptVersion struct {
	backend.ServedVersion
	Since  time.Time
	Schema journal.SavedFormat // of the whole row, which has no other place for it
}

// lockFlow reads and locks a flow's row; in a read (Store.read) it locks nothing.
// When there is none it answers a new one (created), which saveFlow inserts.
func (x *sqlTx) lockFlow(name string) (*flowRow, error) {
	f := &flowRow{name: name}
	var (
		within         int64
		defaults, vlog string
		n              flowNumbers
	)
	q := `SELECT mode, current_v, ramp, ramp_pct, rev, live_within, defaults, vlog
		FROM {flows}
		WHERE name = ?` + x.forUpdate()
	current, ramp, rampPct := n.targets()
	err := x.queryRow(q, name).Scan(&f.mode, current, ramp, rampPct, n.nums.Into("rev", &f.rev), n.nums.Into("live_within", &within), &defaults, &vlog)
	if errors.Is(err, sql.ErrNoRows) {
		f.mode, f.defaults, f.created = backend.ModeFleet, map[int]keptVersion{}, true
		return f, nil
	}
	if err != nil {
		return nil, err
	}
	set, err := n.set(name)
	if err != nil {
		return nil, err
	}
	f.current, f.ramp, f.rampPct, f.liveWithin = set.Current, set.Ramp, set.RampPct, time.Duration(within)
	if err := json.Unmarshal([]byte(defaults), &f.defaults); err != nil {
		return nil, &unreadableFlowError{flow: name, err: fmt.Errorf("defaults: %w", err)}
	}
	if err := json.Unmarshal([]byte(vlog), &f.log); err != nil {
		return nil, &unreadableFlowError{flow: name, err: fmt.Errorf("version log: %w", err)}
	}
	if f.defaults == nil {
		f.defaults = map[int]keptVersion{}
	}
	return f, nil
}

// saveFlow writes a flow's row, which the caller has from lockFlow.
func (x *sqlTx) saveFlow(f *flowRow) error {
	defaults, err := json.Marshal(f.defaults)
	if err != nil {
		return err
	}
	vlog, err := json.Marshal(f.log)
	if err != nil {
		return err
	}
	q := `UPDATE {flows}
		SET mode = ?, current_v = ?, ramp = ?, ramp_pct = ?, rev = ?, live_within = ?, defaults = ?, vlog = ?
		WHERE name = ?`
	if f.created {
		q = `INSERT INTO {flows} (mode, current_v, ramp, ramp_pct, rev, live_within, defaults, vlog, name)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`
		f.created = false
	}
	_, err = x.exec(q, // both statements take these, in this order
		f.mode, f.current, f.ramp, f.rampPct, f.rev, int64(f.liveWithin), string(defaults), string(vlog),
		f.name)
	return err
}

// live reports whether a node counts as live on the flow at now.
func (f *flowRow) live(n nodeRow, now time.Time) bool {
	return backend.LiveNode(n.seen, now, f.liveWithin)
}

// serving is what each node that is live on the flow serves of it.
func (f *flowRow) serving(nodes []nodeRow, now time.Time) []backend.ServedFlow {
	var out []backend.ServedFlow
	for _, n := range nodes {
		if f.live(n, now) {
			out = append(out, n.flow)
		}
	}
	return out
}

// versionsSQL counts the runs of each version that have not ended. Its arguments
// are the status failed, the status changed and the time now. Each worker asks this
// every few minutes, so it reads the index of the status alone: a column that is not in
// that index would cost a read of each run that sleeps. A pruned run has ended.
//
// A running run is due when its worker is dead, and since the end of the lease, which is
// its wake_at: its due_at is when that pass became due, long ago.
//
// Each status is a read of its own. A connection to Postgres keeps the plan of a
// statement it has sent a few times, until the table has new statistics. On a small table
// that had none yet, IN over the statuses gave the plan that reads the whole table, and so
// it did after many runs had come.
var versionsSQL = `SELECT flow, pin, COUNT(*),
		SUM(CASE WHEN status = ? THEN 1 ELSE 0 END),
		SUM(CASE WHEN status = ? THEN 1 ELSE 0 END),
		MIN(CASE WHEN wake_at <= ? THEN CASE status WHEN '` + string(journal.RunRunning) + `' THEN wake_at ELSE due_at END END)
	FROM (` + unendedReads("status, flow, pin, wake_at, due_at") + `) r
	GROUP BY flow, pin
	ORDER BY flow, pin`

// unendedReads reads cols of the runs that have not ended, one status after the other.
func unendedReads(cols string) string {
	reads := make([]string, len(unended))
	for i, status := range unended {
		reads[i] = "SELECT " + cols + " FROM {runs} WHERE status = '" + status + "'"
	}
	return strings.Join(reads, " UNION ALL ")
}

// Versions implements backend.Backend: how many runs of each version have not
// ended, and whether a live worker serves it.
func (b *Backend) Versions(ctx context.Context) ([]backend.VersionCount, error) {
	s := b.s
	now, err := s.Now(ctx) // a read: the database's time, in its own statement
	if err != nil {
		return nil, err
	}
	var out []backend.VersionCount
	args := []any{string(journal.RunFailed), string(journal.RunChanged), nanos(now)}
	err = s.query(ctx, versionsSQL, args, func(rows *sql.Rows) error {
		var (
			c           backend.VersionCount
			pin, oldest int64
			pins, times dbx.Numbers
		)
		if err := rows.Scan(&c.Flow, pins.Into("pin", &pin), &c.Runs, &c.Failed, &c.Changed, times.IntoOrNull("due_at", &oldest)); err != nil {
			return err
		}
		noPin := pins.Take()
		if err := cmp.Or(noPin, times.Take()); err != nil {
			s.warnUnread(ctx, "sqlstore: the count of a flow's versions leaves out what it cannot read of a run", err,
				slog.String("flow", c.Flow), slog.String("row", "versions"))
		}
		if noPin != nil {
			return nil
		}
		c.Pin, c.OldestDue = int(pin), fromNanos(oldest)
		out = append(out, c)
		return nil
	})
	if err != nil {
		return nil, err
	}
	served, err := b.servedNodes(ctx, now)
	if err != nil {
		return nil, err
	}
	for i := range out {
		for _, f := range served[out[i].Flow] {
			if _, ok := f.Body(out[i].Pin); ok {
				out[i].Served = true
				break
			}
		}
	}
	return out, nil
}

// FlowVersion implements backend.FlowVersioner: it reads a flow's version
// setting, and changes it when op.Change is set. ErrLeaseLost says that another
// change came after the revision op.Rev.
func (b *Backend) FlowVersion(ctx context.Context, op backend.FlowVersionOp) (backend.FlowVersions, error) {
	var out backend.FlowVersions
	in := b.s.inTxKeyed
	if !op.Change { // a read takes no lock and waits for none
		in = func(ctx context.Context, fn func(x *sqlTx) error) error { return b.s.read(ctx, laneWork, fn) }
	}
	err := in(ctx, func(x *sqlTx) error {
		row, err := x.lockFlow(op.Flow)
		if err != nil {
			return err
		}
		if row.created && !op.Change { // a read stores nothing: the first claim makes the row, in the mode it asks for
			out = backend.FlowVersions{Flow: op.Flow, Mode: row.mode}
			return nil
		}
		nodes, err := x.nodes(op.Flow)
		if err != nil {
			return err
		}
		now, err := x.now()
		if err != nil {
			return err
		}
		if op.Change {
			if op.Rev != row.rev {
				return fmt.Errorf("%w: flow %s changed since revision %d", journal.ErrLeaseLost, op.Flow, op.Rev)
			}
			row.mode, row.ramp, row.rampPct = op.Mode, op.Ramp, op.RampPct
			if op.Mode != backend.ModeFleet {
				row.current = op.Current
			} else if v := backend.FleetVersion(row.serving(nodes, now)); v != 0 { // 0: the nodes share no version, and it stays
				row.current = v
			}
			row.rev++
			row.log = backend.LogVersion(row.log, backend.VersionChange{
				At:      now,
				By:      op.By,
				Reason:  op.Reason,
				Current: row.current,
				Ramp:    op.Ramp,
				RampPct: op.RampPct,
			})
			if err := x.saveFlow(row); err != nil {
				return err
			}
		}
		out = versionsOf(row, nodes, now)
		return nil
	})
	return out, err
}

// versionsOf is a flow's row with the nodes that are live on it.
func versionsOf(row *flowRow, nodes []nodeRow, now time.Time) backend.FlowVersions {
	out := backend.FlowVersions{
		Flow:    row.name,
		Mode:    row.mode,
		Current: row.current,
		Ramp:    row.ramp,
		RampPct: row.rampPct,
		Rev:     row.rev,
		Log:     slices.Clone(row.log),
	}
	for _, n := range nodes {
		if !row.live(n, now) {
			continue
		}
		out.Nodes = append(out.Nodes, backend.NodeInfo{
			Node:   n.node,
			Seen:   n.seen,
			Bodies: map[string][]backend.ServedVersion{row.name: n.flow.Versions},
		})
	}
	return out
}

// continueTarget is the version a run that continues as new would get, and from
// which older version the bodies of that one take over. from is 0 when a live
// node that serves the target declares none, or no live node serves it; both are
// 0 when the flow has no row.
func (x *sqlTx) continueTarget(st *journal.RunState) (target, from int, err error) {
	var (
		n      flowNumbers
		within int64
	)
	q := "SELECT current_v, ramp, ramp_pct, live_within FROM {flows} WHERE name = ?"
	current, ramp, rampPct := n.targets()
	err = x.queryRow(q, st.Flow).Scan(current, ramp, rampPct, n.nums.Into("live_within", &within))
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	set, err := n.set(st.Flow)
	if err != nil {
		return 0, 0, err
	}
	nodes, err := x.nodes(st.Flow)
	if err != nil {
		return 0, 0, err
	}
	now, err := x.now()
	if err != nil {
		return 0, 0, err
	}
	row := &flowRow{liveWithin: time.Duration(within)}
	target = set.VersionFor(st.Run)
	return target, backend.ContinueFrom(row.serving(nodes, now), target), nil
}

// pinned is a start with what its flow's row gave it: the version it is pinned
// to, and the queue it did not name.
type pinned struct {
	version int
	run     backend.NewRun
}

// pinFor is the version a start gets: its own, or for a start without the flow's
// body (Version 0) the current one of the flow's row, or the ramp's. Such a start
// also takes the queue the row keeps for the version, when it names
// none. ErrUnsupported: the flow has no current version yet, or the version's
// limits say SkipWhenFull, which only a host with the body can judge.
func (x *sqlTx) pinFor(nr backend.NewRun) (pinned, error) {
	if nr.Version > 0 && !nr.FlowDefaults {
		return pinned{nr.Version, nr}, nil
	}
	var (
		n        flowNumbers
		defaults sql.NullString
	)
	q := "SELECT current_v, ramp, ramp_pct, defaults FROM {flows} WHERE name = ?"
	current, ramp, rampPct := n.targets()
	err := x.queryRow(q, nr.Flow).Scan(current, ramp, rampPct, &defaults)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return pinned{run: nr}, err
	}
	set, err := n.set(nr.Flow)
	if err != nil {
		return pinned{run: nr}, err
	}
	if set.Current == 0 && nr.Version == 0 {
		return pinned{run: nr}, fmt.Errorf("%w: flow %s has no current version yet: "+
			"start a worker that serves it, or start the run with its Flow value", journal.ErrUnsupported, nr.Flow)
	}
	version := nr.Version
	if version <= 0 {
		version = set.VersionFor(nr.ID)
	}
	var ds map[int]keptVersion
	if defaults.Valid && defaults.String != "" {
		if err := json.Unmarshal([]byte(defaults.String), &ds); err != nil {
			return pinned{run: nr}, &unreadableFlowError{flow: nr.Flow, err: fmt.Errorf("defaults: %w", err)}
		}
	}
	d := ds[version]
	if d.SkipWhenFull && !nr.LibraryKey {
		return pinned{run: nr}, fmt.Errorf("%w: flow %s limits its starts with SkipWhenFull, "+
			"which a start without its body cannot judge: start it with its Flow value", journal.ErrUnsupported, nr.Flow)
	}
	if nr.Queue == "" {
		nr.Queue = d.Queue
	}
	return pinned{version, nr}, nil
}
