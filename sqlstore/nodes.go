package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/ubgo/workflow/engine/backend"
)

// Heartbeat implements backend.NodeKeeper on the node rows claims write. It
// writes nothing of a flow: its mode and versions move with the next claim,
// which counts this node; so a heartbeat is never noted as that claim's write.
func (b *Backend) Heartbeat(ctx context.Context, n backend.NodeInfo) error {
	for _, name := range slices.Sorted(maps.Keys(n.Bodies)) { // each its own write, as in a claim: no node waits for two flows' rows
		if said, err := b.heartbeatNotDue(name, n.Node, n.Bodies[name]); err != nil {
			return err
		} else if said {
			continue
		}
		blob, err := json.Marshal(backend.ServedFlow{Versions: n.Bodies[name]})
		if err != nil {
			return err
		}
		err = b.s.inTxKeyedLane(ctx, laneClaim, func(_ context.Context, x *sqlTx) error {
			var flowWithin int64
			err := x.tx.QueryRowContext(x.ctx, x.s.sql("SELECT COALESCE(MAX(live_within), 0) FROM "+x.s.name(tblFlows)+" WHERE name = ?"), name).Scan(&flowWithin)
			if err != nil {
				return err
			}
			now, err := x.now()
			if err != nil {
				return err
			}
			return x.upsertNode(name, n.Node, now, string(blob), time.Duration(flowWithin))
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// heartbeatNotDue reports whether a claim or a renewal of this process wrote the
// node with these versions less than a quarter of LiveWithin ago.
func (b *Backend) heartbeatNotDue(flow, node string, versions []backend.ServedVersion) (bool, error) {
	b.mu.Lock()
	last := b.seen[flow+"\x00"+node]
	b.mu.Unlock()
	if last.served == "" || b.nodeWriteDue(flow, node, last.served, last.within) {
		return false, nil
	}
	var old backend.ServedFlow
	err := json.Unmarshal([]byte(last.served), &old)
	same := func(a, b backend.ServedVersion) bool { return reflect.DeepEqual(a, b) } // nil Accepts is not an empty one
	return slices.EqualFunc(old.Versions, versions, same), err
}

// Leave implements backend.NodeKeeper.
func (b *Backend) Leave(ctx context.Context, node string) error {
	err := b.s.inTxLane(ctx, laneClaim, func(_ context.Context, x *sqlTx) error {
		_, err := x.tx.ExecContext(x.ctx, x.s.sql("DELETE FROM "+x.s.name(tblNodes)+" WHERE node = ?"), node)
		return err
	})
	if err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	maps.DeleteFunc(b.seen, func(k string, _ seenNode) bool { return strings.HasSuffix(k, "\x00"+node) })
	return nil
}

// Nodes implements backend.NodeKeeper: one entry per node over its rows of all
// flows. It reads every node row, which are those of the node-rows window.
func (b *Backend) Nodes(ctx context.Context, within time.Duration) (out []backend.NodeInfo, err error) {
	s := b.s
	now, err := s.Now(ctx)
	if err != nil {
		return nil, err
	}
	err = s.query(ctx, "SELECT flow, node, seen, served FROM "+s.name(tblNodes)+" WHERE seen >= ? ORDER BY node, flow", []any{nanos(now.Add(-within))}, func(rows *sql.Rows) error {
		var (
			flow, node, served string
			at                 int64
			f                  backend.ServedFlow
		)
		if err := rows.Scan(&flow, &node, &at, &served); err != nil {
			return err
		}
		if err := json.Unmarshal([]byte(served), &f); err != nil {
			s.log.LogAttrs(ctx, slog.LevelWarn, "sqlstore: a worker's row could not be read", slog.String("node", node), slog.String("flow", flow), slog.String("error", err.Error()))
			return nil // the others are listed
		}
		if len(out) == 0 || out[len(out)-1].Node != node {
			out = append(out, backend.NodeInfo{Node: node, Bodies: map[string][]backend.ServedVersion{}})
		}
		n := &out[len(out)-1]
		n.Bodies[flow] = f.Versions
		if seen := fromNanos(at); seen.After(n.Seen) {
			n.Seen = seen
		}
		return nil
	})
	return out, err
}

// nodeRow is one node's row on a flow.
type nodeRow struct {
	node string
	seen time.Time
	flow backend.ServedFlow
}

// seenNode is what this process last wrote of a node on a flow row.
type seenNode struct {
	at     time.Time
	served string
	within time.Duration // the LiveWithin of the claim that wrote it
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

// serveAll records the claiming node on each flow's row, skipping a flow
// this process recorded with the same versions within a quarter of
// LiveWithin.
func (b *Backend) serveAll(ctx context.Context, req backend.ClaimRequest) error {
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
		if !b.nodeWriteDue(name, req.Node, string(served), req.LiveWithin) {
			continue
		}
		err = b.s.inTxKeyedLane(ctx, laneClaim, func(_ context.Context, x *sqlTx) error { // the first step of a claim
			return x.serve(name, f, string(served), req)
		})
		if err != nil {
			return err
		}
		b.noteNodeWrite(name, req.Node, string(served), req.LiveWithin)
	}
	return nil
}

// nodeWriteDue reports whether a node's record on a flow is nodeWriteDue for a write.
func (b *Backend) nodeWriteDue(flow, node, served string, within time.Duration) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	last, ok := b.seen[flow+"\x00"+node]
	return !ok || last.served != served || within <= 0 || b.s.clock.now().Sub(last.at) >= within/4
}

func (b *Backend) noteNodeWrite(flow, node, served string, within time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.seen[flow+"\x00"+node] = seenNode{at: b.s.clock.now(), served: served, within: within}
}

// renewGap is how often a renewal writes its node's time: a quarter of
// LiveWithin, as a claim does, and at most once a second.
func renewGap(last seenNode) time.Duration { return max(time.Second, last.within/4) }

// serve writes a node's claim on a flow's row and, in fleet mode, moves
// the current version to the highest one every live node serves.
func (x *sqlTx) serve(name string, f backend.ServedFlow, served string, req backend.ClaimRequest) error {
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
		if v := backend.FleetVersion(row.serving(nodes, now)); v != 0 && v != row.current {
			row.current = v
			row.rev++
			row.log = backend.LogVersion(row.log, backend.VersionChange{At: now, By: "fleet", Current: v})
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
	b.noteNodeWrite(flow, node, last.served, last.within)
}

// servedNodes is what every live node serves, per flow.
func (b *Backend) servedNodes(ctx context.Context, now time.Time) (map[string][]backend.ServedFlow, error) {
	s := b.s
	out := map[string][]backend.ServedFlow{}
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
		if backend.LiveNode(n.seen, now, time.Duration(within)) {
			out[flow] = append(out[flow], n.flow)
		}
		return nil
	})
	return out, err
}
