package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// maxLog is how many version changes a flow row keeps.
const maxLog = 100

// flowRow is a flow's row as a transaction reads and writes it.
type flowRow struct {
	name       string
	mode       string // "fleet" (the default) or "set"
	current    int
	ramp       int
	rampPct    int
	rev        int64
	liveWithin time.Duration
	defaults   map[int]keptVersion
	log        []engine.VersionChange
	created    bool
}

// keptVersion is a version's defaults as the flow row keeps them, with when
// the worker they came from started (ServedFlow.Since).
type keptVersion struct {
	engine.ServedVersion
	Since time.Time
}

// nodeRow is one node's row on a flow.
type nodeRow struct {
	node string
	seen time.Time
	flow engine.ServedFlow
}

// lockFlow reads and locks a flow's row, making it when there is none.
func (x *sqlTx) lockFlow(name string) (*flowRow, error) {
	s := x.s
	f := &flowRow{name: name}
	var (
		within         int64
		defaults, vlog string
	)
	q := s.sql("SELECT mode, current_v, ramp, ramp_pct, rev, live_within, defaults, vlog FROM " + s.name(tblFlows) + " WHERE name = ?" + s.forUpdate())
	err := x.tx.QueryRowContext(x.ctx, q, name).Scan(&f.mode, &f.current, &f.ramp, &f.rampPct, &f.rev, &within, &defaults, &vlog)
	if errors.Is(err, sql.ErrNoRows) {
		f.mode, f.defaults, f.created = "fleet", map[int]keptVersion{}, true
		return f, nil
	}
	if err != nil {
		return nil, err
	}
	f.liveWithin = time.Duration(within)
	if err := json.Unmarshal([]byte(defaults), &f.defaults); err != nil {
		return nil, fmt.Errorf("sqlstore: flow %s defaults: %w", name, err)
	}
	if err := json.Unmarshal([]byte(vlog), &f.log); err != nil {
		return nil, fmt.Errorf("sqlstore: flow %s version log: %w", name, err)
	}
	if f.defaults == nil {
		f.defaults = map[int]keptVersion{}
	}
	return f, nil
}

// saveFlow writes a flow's row.
func (x *sqlTx) saveFlow(f *flowRow) error {
	s := x.s
	defaults, err := json.Marshal(f.defaults)
	if err != nil {
		return err
	}
	vlog, err := json.Marshal(f.log)
	if err != nil {
		return err
	}
	args := []any{f.mode, f.current, f.ramp, f.rampPct, f.rev, int64(f.liveWithin), string(defaults), string(vlog), f.name}
	q := "UPDATE " + s.name(tblFlows) + " SET mode = ?, current_v = ?, ramp = ?, ramp_pct = ?, rev = ?, live_within = ?, defaults = ?, vlog = ? WHERE name = ?"
	if f.created {
		q = "INSERT INTO " + s.name(tblFlows) + " (mode, current_v, ramp, ramp_pct, rev, live_within, defaults, vlog, name) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
		f.created = false
	}
	_, err = x.tx.ExecContext(x.ctx, s.sql(q), args...)
	return err
}

// nodes reads every node row of a flow.
func (x *sqlTx) nodes(flow string) ([]nodeRow, error) {
	s := x.s
	rows, err := x.tx.QueryContext(x.ctx, s.sql("SELECT node, seen, served FROM "+s.name(tblNodes)+" WHERE flow = ? ORDER BY node"), flow)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []nodeRow
	for rows.Next() {
		n, err := scanNode(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

func scanNode(sc interface{ Scan(...any) error }) (nodeRow, error) {
	var (
		n      nodeRow
		seen   int64
		served string
	)
	if err := sc.Scan(&n.node, &seen, &served); err != nil {
		return n, err
	}
	n.seen = fromNanos(seen)
	return n, json.Unmarshal([]byte(served), &n.flow)
}

// live reports whether a node counts as live on the flow at now.
func (f *flowRow) live(n nodeRow, now time.Time) bool {
	return f.liveWithin <= 0 || now.Sub(n.seen) <= f.liveWithin
}

// fleetVersion is the highest version every live node serves: one it has
// a body of, or a body that upgrades from it (design 4.9 point 7). Zero
// when the live nodes share none.
func (f *flowRow) fleetVersion(nodes []nodeRow, now time.Time) int {
	best := 0
	for _, n := range nodes {
		if !f.live(n, now) {
			continue
		}
		for _, v := range n.flow.Versions {
			if v.Version > best && f.everyLiveRuns(nodes, v.Version, now) {
				best = v.Version
			}
		}
	}
	return best
}

// everyLiveRuns reports whether every live node has a body for version v.
func (f *flowRow) everyLiveRuns(nodes []nodeRow, v int, now time.Time) bool {
	for _, n := range nodes {
		if !f.live(n, now) {
			continue
		}
		if _, ok := n.flow.Body(v); !ok {
			return false
		}
	}
	return true
}

func appendLog(log []engine.VersionChange, c engine.VersionChange) []engine.VersionChange {
	log = append(log, c)
	if len(log) > maxLog {
		log = log[len(log)-maxLog:]
	}
	return log
}

// serveAll records the claiming node on each flow's row, skipping a flow
// this process recorded with the same versions within a quarter of
// LiveWithin.
func (b *Backend) serveAll(ctx context.Context, req engine.ClaimRequest) error {
	names := make([]string, 0, len(req.Flows))
	for name := range req.Flows {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		f := req.Flows[name]
		served, err := json.Marshal(f)
		if err != nil {
			return err
		}
		if !b.due(name, req.Node, string(served), req.LiveWithin) {
			continue
		}
		err = b.s.inTxKeyedLane(ctx, laneClaim, func(_ context.Context, x *sqlTx) error { // the first step of a claim
			return x.serve(name, f, string(served), req)
		})
		if err != nil {
			return err
		}
		b.mark(name, req.Node, string(served), req.LiveWithin)
	}
	return nil
}

// due reports whether a node's record on a flow is due for a write.
func (b *Backend) due(flow, node, served string, within time.Duration) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	last, ok := b.seen[flow+"\x00"+node]
	return !ok || last.served != served || within <= 0 || b.s.clock.now().Sub(last.at) >= within/4
}

func (b *Backend) mark(flow, node, served string, within time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.seen[flow+"\x00"+node] = seenNode{at: b.s.clock.now(), served: served, within: within}
}

// renewGap is how often a renewal writes its node's time: a quarter of
// LiveWithin, as a claim does, and at most once a second (round 3 review
// M8: once a second whatever LiveWithin was).
func renewGap(last seenNode) time.Duration { return max(time.Second, last.within/4) }

// serve writes a node's claim on a flow's row and, in fleet mode, moves
// the current version to the highest one every live node serves.
func (x *sqlTx) serve(name string, f engine.ServedFlow, served string, req engine.ClaimRequest) error {
	row, err := x.lockFlow(name)
	if err != nil {
		return err
	}
	if row.created && req.Manual {
		row.mode = "set"
	}
	now, err := x.now()
	if err != nil {
		return err
	}
	if req.LiveWithin > 0 {
		row.liveWithin = req.LiveWithin
	}
	for _, v := range f.Versions {
		if old, ok := row.defaults[v.Version]; !ok || f.Since.After(old.Since) { // a claim never brings back a version's older defaults
			row.defaults[v.Version] = keptVersion{ServedVersion: v, Since: f.Since}
		}
	}
	if row.created {
		if err := x.saveFlow(row); err != nil {
			return err
		}
	}
	if err := x.upsertNode(name, req.Node, now, served, row.liveWithin); err != nil {
		return err
	}
	if row.mode == "fleet" || row.current == 0 { // a row born in manual mode still gets its first current version
		nodes, err := x.nodes(name)
		if err != nil {
			return err
		}
		if v := row.fleetVersion(nodes, now); v != 0 && v != row.current {
			row.current = v
			row.rev++
			row.log = appendLog(row.log, engine.VersionChange{At: now, By: "fleet", Current: v})
		}
	}
	return x.saveFlow(row)
}

// upsertNode writes a node's time and versions on a flow.
func (x *sqlTx) upsertNode(flow, node string, now time.Time, served string, liveWithin time.Duration) error {
	s := x.s
	res, err := x.tx.ExecContext(x.ctx, s.sql("UPDATE "+s.name(tblNodes)+" SET seen = ?, served = ? WHERE flow = ? AND node = ?"), nanos(now), served, flow, node)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n > 0 {
		return err
	}
	// A new node of the flow: forget the rows of nodes not seen for the
	// node-rows window, so the rows every claim reads stay the nodes of
	// that window, not every process that ever served the flow (6.9).
	keep := max(s.nodeRows, 4*liveWithin)
	if _, err := x.tx.ExecContext(x.ctx, s.sql("DELETE FROM "+s.name(tblNodes)+" WHERE flow = ? AND seen < ?"), flow, nanos(now.Add(-keep))); err != nil {
		return err
	}
	// A heartbeat does not hold the flow's row, so the same node may be new twice.
	_, err = x.tx.ExecContext(x.ctx, s.sql("INSERT INTO "+s.name(tblNodes)+" (flow, node, seen, served) VALUES (?, ?, ?, ?) ON CONFLICT (flow, node) DO UPDATE SET seen = excluded.seen, served = excluded.served"), flow, node, nanos(now), served)
	return err
}

// renewed refreshes a node's time on a flow's row inside a renewal's
// write (Renew's contract), at most once a second per flow and node.
func (b *Backend) renewed(x *sqlTx, now time.Time, flow, node string) error {
	if node == "" {
		return nil
	}
	b.mu.Lock()
	last, ok := b.seen[flow+"\x00"+node]
	b.mu.Unlock()
	if ok && b.s.clock.now().Sub(last.at) < renewGap(last) {
		return nil
	}
	s := b.s
	_, err := x.tx.ExecContext(x.ctx, s.sql("UPDATE "+s.name(tblNodes)+" SET seen = ? WHERE flow = ? AND node = ?"), nanos(now), flow, node)
	return err
}

// renewedAt records, after a renewal committed, that its node's time was
// written; a node this process has not served yet is marked too, so it
// writes once per renewGap at most.
func (b *Backend) renewedAt(flow, node string) {
	if node == "" {
		return
	}
	b.mu.Lock()
	last, ok := b.seen[flow+"\x00"+node]
	b.mu.Unlock()
	if ok && b.s.clock.now().Sub(last.at) < renewGap(last) {
		return
	}
	b.mark(flow, node, last.served, last.within)
}

// Versions implements engine.Backend: one grouped read of the live runs,
// and the node rows.
func (b *Backend) Versions(ctx context.Context) ([]engine.VersionCount, error) {
	s := b.s
	now, err := s.Now(ctx) // a read: the database's time, in its own statement
	if err != nil {
		return nil, err
	}
	var out []engine.VersionCount
	err = s.query(ctx, "SELECT flow, pin, COUNT(*), SUM(CASE WHEN status = ? THEN 1 ELSE 0 END), SUM(CASE WHEN status = ? THEN 1 ELSE 0 END), MIN(CASE WHEN wake_at <= ? THEN due_at END) FROM "+s.name(tblRuns)+
		" WHERE status IN "+unendedStatuses+" AND pruned = 0 GROUP BY flow, pin ORDER BY flow, pin", []any{string(journal.RunFailed), string(journal.RunChanged), nanos(now)}, func(rows *sql.Rows) error {
		var (
			c      engine.VersionCount
			oldest sql.NullInt64
		)
		if err := rows.Scan(&c.Flow, &c.Pin, &c.Runs, &c.Failed, &c.Changed, &oldest); err != nil {
			return err
		}
		c.OldestDue = fromNanos(oldest.Int64)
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

// servedNodes is what every live node serves, per flow.
func (b *Backend) servedNodes(ctx context.Context, now time.Time) (map[string][]engine.ServedFlow, error) {
	s := b.s
	out := map[string][]engine.ServedFlow{}
	err := s.query(ctx, "SELECT n.node, n.seen, n.served, n.flow, f.live_within FROM "+s.name(tblNodes)+" n JOIN "+
		s.name(tblFlows)+" f ON f.name = n.flow", nil, func(rows *sql.Rows) error {
		var (
			n            nodeRow
			seen, within int64
			served, flow string
		)
		if err := rows.Scan(&n.node, &seen, &served, &flow, &within); err != nil {
			return err
		}
		n.seen = fromNanos(seen)
		if err := json.Unmarshal([]byte(served), &n.flow); err != nil {
			return err
		}
		if (&flowRow{liveWithin: time.Duration(within)}).live(n, now) {
			out[flow] = append(out[flow], n.flow)
		}
		return nil
	})
	return out, err
}

// Live implements engine.Lister.
func (b *Backend) Live(ctx context.Context, flow string, pin, n int) (out []workflow.RunID, err error) {
	if n <= 0 {
		return nil, nil
	}
	err = b.s.read(ctx, laneWork, func(_ context.Context, x *sqlTx) error {
		ids, err := x.unended(flow, pin, "", "", n)
		for _, id := range ids {
			out = append(out, workflow.RunID(id))
		}
		return err
	})
	return out, err
}

// Done implements engine.Lister. It sorts every done run of the version.
func (b *Backend) Done(ctx context.Context, flow string, pin, n int) (out []workflow.RunID, err error) {
	if n <= 0 {
		return nil, nil
	}
	err = b.s.read(ctx, laneWork, func(_ context.Context, x *sqlTx) error {
		ids, err := x.strings("SELECT id FROM "+x.s.name(tblRuns)+" WHERE status = ? AND flow = ? AND pin = ? AND pruned = 0 ORDER BY ended_at DESC, id LIMIT ?",
			string(journal.RunDone), flow, pin, n)
		for _, id := range ids {
			out = append(out, workflow.RunID(id))
		}
		return err
	})
	return out, err
}

// FlowVersion implements engine.FlowVersioner.
func (b *Backend) FlowVersion(ctx context.Context, op engine.FlowVersionOp) (engine.FlowVersions, error) {
	var out engine.FlowVersions
	err := b.s.inTxKeyed(ctx, func(_ context.Context, x *sqlTx) error {
		row, err := x.lockFlow(op.Flow)
		if err != nil {
			return err
		}
		if row.created && !op.Change { // a read stores nothing: the first claim makes the row, in the mode it asks for
			out = engine.FlowVersions{Flow: op.Flow, Mode: row.mode}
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
			if op.Mode != "fleet" {
				row.current = op.Current
			} else if v := row.fleetVersion(nodes, now); v != 0 { // no version every live node serves: it stays (4.9 point 7)
				row.current = v
			}
			row.rev++
			row.log = appendLog(row.log, engine.VersionChange{At: now, By: op.By, Reason: op.Reason, Current: row.current, Ramp: op.Ramp, RampPct: op.RampPct})
		}
		if op.Change {
			if err := x.saveFlow(row); err != nil {
				return err
			}
		}
		out = versionsOf(row, nodes, now)
		return nil
	})
	return out, err
}

func versionsOf(row *flowRow, nodes []nodeRow, now time.Time) engine.FlowVersions {
	out := engine.FlowVersions{Flow: row.name, Mode: row.mode, Current: row.current, Ramp: row.ramp, RampPct: row.rampPct, Rev: row.rev, Log: slices.Clone(row.log)}
	for _, n := range nodes {
		if !row.live(n, now) {
			continue
		}
		info := engine.NodeInfo{Node: n.node, Seen: n.seen, Flows: map[string][]int{}, Bodies: map[string][]engine.ServedVersion{row.name: n.flow.Versions}}
		for _, v := range n.flow.Versions {
			info.Flows[row.name] = append(info.Flows[row.name], v.Version)
		}
		out.Nodes = append(out.Nodes, info)
	}
	return out
}

// continueTarget is the version the flow row gives a new run with the
// run's id, and the ContinueFrom every live node serving it declares on
// its body of that version (0 when one declares none, or no live node
// serves it): the memory backend's rule, read in the settle's write.
func (x *sqlTx) continueTarget(st *journal.RunState) (target, from int, err error) {
	s := x.s
	var (
		cur, ramp, pct int
		within         int64
	)
	q := s.sql("SELECT current_v, ramp, ramp_pct, live_within FROM " + s.name(tblFlows) + " WHERE name = ?")
	err = x.tx.QueryRowContext(x.ctx, q, st.Flow).Scan(&cur, &ramp, &pct, &within)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	target = cur
	if ramp > 0 && rampShare(st.Run) < pct {
		target = ramp
	}
	nodes, err := x.nodes(st.Flow)
	if err != nil {
		return 0, 0, err
	}
	row := &flowRow{liveWithin: time.Duration(within)}
	now, err := x.now()
	if err != nil {
		return 0, 0, err
	}
	for _, n := range nodes {
		if !row.live(n, now) {
			continue
		}
		for _, v := range n.flow.Versions {
			if v.Version != target {
				continue
			}
			if v.ContinueFrom == 0 {
				return target, 0, nil
			}
			from = max(from, v.ContinueFrom)
		}
	}
	return target, from, nil
}
