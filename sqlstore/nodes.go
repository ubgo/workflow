package sqlstore

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// Heartbeat implements backend.NodeKeeper: it writes the rows a claim of the node
// would. It leaves a flow's version alone, which moves with the next claim, so it
// is not noted as a write that spares that claim its own. Each flow is a write of
// its own, as in a claim.
func (b *Backend) Heartbeat(ctx context.Context, n backend.NodeInfo) error {
	for _, name := range slices.Sorted(maps.Keys(n.Bodies)) {
		if said, err := b.heartbeatNotDue(nodeKey{name, n.Node}, n.Bodies[name]); err != nil {
			return err
		} else if said {
			continue
		}
		blob, err := json.Marshal(backend.ServedFlow{Versions: n.Bodies[name]})
		if err != nil {
			return err
		}
		err = b.s.inTxKeyedLane(ctx, laneClaim, func(x *sqlTx) error {
			var flowWithin int64
			var nums dbx.Numbers
			q := "SELECT COALESCE(MAX(live_within), 0) FROM {flows} WHERE name = ?"
			if err := x.queryRow(q, name).Scan(nums.Into("live_within", &flowWithin)); err != nil {
				return err
			}
			if err := nums.Take(); err != nil {
				return &unreadableFlowError{flow: name, err: err}
			}
			now, err := x.now()
			if err != nil {
				return err
			}
			return x.upsertNode(name, n.Node, now, string(blob), time.Duration(flowWithin))
		})
		if err != nil && !b.flowUnread(ctx, name, err) {
			return err
		}
	}
	return nil
}

// heartbeatNotDue reports whether a claim or a renewal of this process wrote the
// node's row with these versions less than a quarter of LiveWithin ago.
func (b *Backend) heartbeatNotDue(k nodeKey, versions []backend.ServedVersion) (bool, error) {
	last, _, _ := b.lastWrite(k)
	if last.served == "" || b.nodeWriteDue(k, last.served, last.within) {
		return false, nil
	}
	var old backend.ServedFlow
	err := json.Unmarshal([]byte(last.served), &old)
	same := func(a, b backend.ServedVersion) bool { return reflect.DeepEqual(a, b) } // nil Accepts is not an empty one
	return slices.EqualFunc(old.Versions, versions, same), err
}

// Leave implements backend.NodeKeeper: it deletes the node's rows of all flows.
func (b *Backend) Leave(ctx context.Context, node string) error {
	err := b.s.inTxLane(ctx, laneClaim, func(x *sqlTx) error {
		_, err := x.exec("DELETE FROM {flow_nodes} WHERE node = ?", node)
		return err
	})
	if err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	maps.DeleteFunc(b.seen, func(k nodeKey, _ seenNode) bool { return k.node == node })
	return nil
}

// Nodes implements backend.NodeKeeper: one entry for each node seen within the
// time, with what it serves of every flow. A row that does not decode is logged
// and left out.
func (b *Backend) Nodes(ctx context.Context, within time.Duration) (out []backend.NodeInfo, err error) {
	s := b.s
	now, err := s.Now(ctx)
	if err != nil {
		return nil, err
	}
	q := "SELECT flow, node, seen, served FROM {flow_nodes} WHERE seen >= ? ORDER BY node, flow"
	err = s.query(ctx, q, []any{nanos(now.Add(-within))}, func(rows *sql.Rows) error {
		var (
			flow, node, served string
			at                 int64
			nums               dbx.Numbers
		)
		if err := rows.Scan(&flow, &node, nums.Into("seen", &at), &served); err != nil {
			return err
		}
		f, ok := s.readServed(ctx, flow, node, served, nums.Take())
		if !ok {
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

// nodeKey names a node's row on a flow.
type nodeKey struct{ flow, node string }

// seenNode is what this process last wrote of a node's row.
type seenNode struct {
	at     time.Time
	served string
	within time.Duration // the LiveWithin of the claim that wrote it
}

// lastWrite is what this process last wrote of a node's row and how long ago; ok
// is false when it wrote none.
func (b *Backend) lastWrite(k nodeKey) (last seenNode, ago time.Duration, ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	last, ok = b.seen[k]
	return last, b.s.clock.now().Sub(last.at), ok
}

// noteWrite keeps what was just written of a node's row.
func (b *Backend) noteWrite(k nodeKey, served string, within time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.seen[k] = seenNode{at: b.s.clock.now(), served: served, within: within}
}

// nodes reads the node rows of a flow, but those it cannot read (readServed).
func (x *sqlTx) nodes(flow string) ([]nodeRow, error) {
	type row struct {
		node, served string
		seen         int64
		bad          error
	}
	scan := func(sc scanner) (r row, err error) {
		var nums dbx.Numbers
		err = sc.Scan(&r.node, nums.Into("seen", &r.seen), &r.served)
		r.bad = nums.Take()
		return r, err
	}
	rows, err := queryAll(x, scan, "SELECT node, seen, served FROM {flow_nodes} WHERE flow = ? ORDER BY node", flow)
	if err != nil {
		return nil, err
	}
	var out []nodeRow
	for _, r := range rows {
		if f, ok := x.s.readServed(x.ctx, flow, r.node, r.served, r.bad); ok {
			out = append(out, nodeRow{node: r.node, seen: fromNanos(r.seen), flow: f})
		}
	}
	return out, nil
}

// readServed decodes what a node's row says it serves of a flow. A row it cannot
// read, such as one of a newer release, is logged and counts as no worker, so that
// it does not stop the flow for the others. bad is what was wrong with its number columns.
func (s *Store) readServed(ctx context.Context, flow, node, served string, bad error) (f backend.ServedFlow, ok bool) {
	if err := cmp.Or(bad, json.Unmarshal([]byte(served), &f)); err != nil {
		s.warnUnread(ctx, "sqlstore: a worker's row could not be read", err, slog.String("node", node), slog.String("flow", flow))
		return f, false
	}
	return f, true
}

// serveAll is the first step of a claim: it writes what the node serves of each
// flow, where that is due (nodeWriteDue). Each flow is a write of its own, so no
// node waits for the rows of two flows. It returns the flows the claim goes on with:
// all but those whose row it cannot read, which are logged and tried again by the next
// claim.
func (b *Backend) serveAll(ctx context.Context, req backend.ClaimRequest) (map[string]backend.ServedFlow, error) {
	flows := req.Flows
	for _, name := range slices.Sorted(maps.Keys(req.Flows)) {
		k, f := nodeKey{name, req.Node}, req.Flows[name]
		served, err := json.Marshal(f)
		if err != nil {
			return nil, err
		}
		if !b.nodeWriteDue(k, string(served), req.LiveWithin) {
			continue
		}
		err = b.s.inTxKeyedLane(ctx, laneClaim, func(x *sqlTx) error {
			return x.serve(name, f, string(served), req)
		})
		if b.flowUnread(ctx, name, err) {
			if len(flows) == len(req.Flows) { // the engine's own map stays as it is
				flows = maps.Clone(flows)
			}
			delete(flows, name)
			continue
		}
		if err != nil {
			return nil, err
		}
		b.noteWrite(k, string(served), req.LiveWithin)
	}
	return flows, nil
}

// flowUnread reports whether err says that the row of the flow cannot be read, and logs it.
func (b *Backend) flowUnread(ctx context.Context, name string, err error) bool {
	var bad *unreadableFlowError
	if !errors.As(err, &bad) {
		return false
	}
	b.s.warnUnread(ctx, "sqlstore: a flow's row could not be read; no run of the flow is claimed", bad.err,
		slog.String("flow", name), slog.String("row", "flow"))
	return true
}

// nodeWriteDue reports whether a claim has to write its node's row: it serves
// other versions now, or a quarter of LiveWithin has passed.
func (b *Backend) nodeWriteDue(k nodeKey, served string, within time.Duration) bool {
	last, ago, ok := b.lastWrite(k)
	return !ok || last.served != served || within <= 0 || ago >= within/4
}

// renewalDue reports whether a renewal has to write its node's time: a quarter
// of LiveWithin has passed, as in a claim, but at most once a second.
func (b *Backend) renewalDue(k nodeKey) (last seenNode, due bool) {
	last, ago, ok := b.lastWrite(k)
	return last, !ok || ago >= max(time.Second, last.within/4)
}

// serve writes a claiming node's row of a flow and keeps the defaults of the
// versions it serves. In fleet mode it then moves the flow's current version to
// the highest one that every live node serves.
func (x *sqlTx) serve(name string, f backend.ServedFlow, served string, req backend.ClaimRequest) error {
	row, err := x.lockFlow(name)
	if err != nil {
		return err
	}
	if row.created && req.Manual {
		row.mode = backend.ModeSet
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
	if row.mode == backend.ModeFleet || row.current == 0 { // a row born in manual mode still gets its first current version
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

// upsertNode writes a node's row of a flow: when it was seen and what it serves.
func (x *sqlTx) upsertNode(flow, node string, now time.Time, served string, liveWithin time.Duration) error {
	n, err := x.exec("UPDATE {flow_nodes} SET seen = ?, served = ? WHERE flow = ? AND node = ?", nanos(now), served, flow, node)
	if err != nil || n > 0 {
		return err
	}
	// A new node of the flow: forget the ones not seen for long (WithNodeRows).
	// Claims read these rows, and every start of a worker process adds one.
	keep := max(x.s.nodeRows, 4*liveWithin)
	if _, err := x.exec("DELETE FROM {flow_nodes} WHERE flow = ? AND seen < ?", flow, nanos(now.Add(-keep))); err != nil {
		return err
	}
	// A heartbeat does not hold the flow's row, so the same node may be new twice.
	q := `INSERT INTO {flow_nodes} (flow, node, seen, served)
		VALUES (?, ?, ?, ?)
		ON CONFLICT (flow, node) DO UPDATE SET seen = excluded.seen, served = excluded.served`
	_, err = x.exec(q, flow, node, nanos(now), served)
	return err
}

// renewed writes the node's time in the transaction that renews a lease, when
// that is due; there is false when the node has no row to write it in. The caller calls
// renewedAt after the commit.
func (b *Backend) renewed(x *sqlTx, now time.Time, flow, node string) (there bool, err error) {
	if node == "" {
		return true, nil
	}
	if _, due := b.renewalDue(nodeKey{flow, node}); !due {
		return true, nil
	}
	n, err := x.exec("UPDATE {flow_nodes} SET seen = ? WHERE flow = ? AND node = ?", nanos(now), flow, node)
	return n > 0, err
}

// renewedAt notes, after the commit, that a renewal wrote its node's time. A node for which
// this process has not claimed yet is noted too, so it writes no more often than renewalDue
// says. So is one whose row is not there, since another worker forgot it (upsertNode), but
// as one that serves nothing: the next heartbeat or claim then writes the row again.
func (b *Backend) renewedAt(flow, node string, there bool) {
	if node == "" {
		return
	}
	k := nodeKey{flow, node}
	if last, due := b.renewalDue(k); due {
		if !there {
			last.served = ""
		}
		b.noteWrite(k, last.served, last.within)
	}
}

// servedNodes is what every live node serves, by flow.
func (b *Backend) servedNodes(ctx context.Context, now time.Time) (map[string][]backend.ServedFlow, error) {
	out := map[string][]backend.ServedFlow{}
	q := `SELECT n.node, n.seen, n.served, n.flow, f.live_within
		FROM {flow_nodes} n
		JOIN {flows} f ON f.name = n.flow`
	err := b.s.query(ctx, q, nil, func(rows *sql.Rows) error {
		var (
			seen, within       int64
			node, served, flow string
			row, set           dbx.Numbers // of the worker's row, and of the flow's
		)
		if err := rows.Scan(&node, row.Into("seen", &seen), &served, &flow, set.Into("live_within", &within)); err != nil {
			return err
		}
		if err := set.Take(); err != nil && b.flowUnread(ctx, flow, &unreadableFlowError{flow: flow, err: err}) {
			return nil
		}
		bad := row.Take()
		if bad == nil && !backend.LiveNode(fromNanos(seen), now, time.Duration(within)) {
			return nil
		}
		if f, ok := b.s.readServed(ctx, flow, node, served, bad); ok {
			out[flow] = append(out[flow], f)
		}
		return nil
	})
	return out, err
}
