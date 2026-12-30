package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow/engine/backend"
)

// Heartbeat implements backend.NodeKeeper on the node rows claims write. It
// writes nothing of a flow: its mode and versions move with the next claim,
// which counts this node; so a heartbeat is never noted as that claim's write.
func (b *Backend) Heartbeat(ctx context.Context, n backend.NodeInfo) error {
	served := servedBy(n)
	for _, name := range slices.Sorted(maps.Keys(served)) { // each its own write, as in a claim: no node waits for two flows' rows
		if said, err := b.justSaid(name, n.Node, served[name].Versions); err != nil {
			return err
		} else if said {
			continue
		}
		blob, err := json.Marshal(served[name])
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

// justSaid reports whether a claim or a renewal of this process wrote the
// node with these versions less than a quarter of LiveWithin ago.
func (b *Backend) justSaid(flow, node string, versions []backend.ServedVersion) (bool, error) {
	b.mu.Lock()
	last := b.seen[flow+"\x00"+node]
	b.mu.Unlock()
	if last.served == "" || b.due(flow, node, last.served, last.within) {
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

// servedBy is what a node says it serves: the bodies it declares, and of a flow
// it declares none of the versions alone.
func servedBy(n backend.NodeInfo) map[string]backend.ServedFlow {
	out := map[string]backend.ServedFlow{}
	for name, vs := range n.Flows {
		var f backend.ServedFlow
		for _, v := range vs {
			f.Versions = append(f.Versions, backend.ServedVersion{Version: v})
		}
		out[name] = f
	}
	for name, vs := range n.Bodies {
		out[name] = backend.ServedFlow{Versions: vs}
	}
	return out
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
			out = append(out, backend.NodeInfo{Node: node, Flows: map[string][]int{}, Bodies: map[string][]backend.ServedVersion{}})
		}
		n := &out[len(out)-1]
		n.Bodies[flow] = f.Versions
		for _, v := range f.Versions {
			n.Flows[flow] = append(n.Flows[flow], v.Version)
		}
		if seen := fromNanos(at); seen.After(n.Seen) {
			n.Seen = seen
		}
		return nil
	})
	return out, err
}
