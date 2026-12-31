package enginetest_test

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
)

// newRun is a queued run of flow on version 1, due now. fp stands for its input.
func newRun(flow, fp string) backend.NewRun {
	return backend.NewRun{ID: journal.NewRunID(), Flow: flow, Instance: journal.NewInstanceID(), Input: []byte(`{}`),
		InputFP: "sha256:" + fp, Codec: "json", KeyHash: "sha256", Version: 1}
}

// planRun is a run of flow "plan".
func planRun() backend.NewRun { return newRun("plan", "plan") }

// queuedRun is a run of flow whose key is hashed by keyHash.
func queuedRun(flow, keyHash string) backend.NewRun {
	nr := newRun(flow, "r")
	nr.KeyHash = keyHash
	return nr
}

// queryRun is a run of flow "q", with labels.
func queryRun(labels map[string]string) backend.NewRun {
	nr := newRun("q", "q")
	nr.Labels = labels
	return nr
}

// oneAtATime is a run under a key that takes one run and refuses the next.
func oneAtATime() backend.NewRun {
	nr := planRun()
	nr.Limits = []journal.LimitKey{{Key: "reindex", Max: 1, SkipWhenFull: true}}
	return nr
}

// claimBy asks for up to n runs of the flows on version 1, for a worker of node.
func claimBy(node string, lease time.Duration, n int, flows ...string) backend.ClaimRequest {
	req := backend.ClaimRequest{Node: node, Max: n, Lease: lease, Holds: []string{"codec:json"}, LiveWithin: time.Minute,
		Flows: map[string]backend.ServedFlow{}}
	for _, f := range flows {
		req.Flows[f] = backend.ServedFlow{Versions: []backend.ServedVersion{{Version: 1}}}
	}
	return req
}

// planClaim asks for up to n runs of flow "plan".
func planClaim(n int) backend.ClaimRequest { return claimBy("n1", time.Minute, n, "plan") }

// claimOf is planClaim for another flow and another node, "n".
func claimOf(flow string, max int) backend.ClaimRequest { return claimBy("n", time.Minute, max, flow) }

// frozenClaim is planClaim of a node under a lease of its own.
func frozenClaim(node string, n int, lease time.Duration) backend.ClaimRequest {
	return claimBy(node, lease, n, "plan")
}

// cloneRun copies the row of run tmpl n times in one statement, as rows of
// their own ids and no key: a backlog made at the speed of the database. A
// clone is never begun (its state names tmpl), only read by the claim index.
func cloneRun(t *testing.T, s *sqlstore.Store, table, tmpl string, n int) {
	t.Helper()
	ctx := context.Background()
	rows, err := s.DB().QueryContext(ctx, "SELECT * FROM "+table+" WHERE 1 = 0")
	if err != nil {
		t.Fatal(err)
	}
	cols, err := rows.Columns()
	_ = rows.Close()
	if err != nil {
		t.Fatal(err)
	}
	sel := make([]string, len(cols))
	for i, c := range cols {
		switch c {
		case "id":
			sel[i] = "'c' || i"
		case "key_hash", "key_ref":
			sel[i] = "NULL"
		default:
			sel[i] = c
		}
	}
	q := "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < " + strconv.Itoa(n) + ") INSERT INTO " + table +
		" (" + strings.Join(cols, ", ") + ") SELECT " + strings.Join(sel, ", ") + " FROM " + table + ", n WHERE id = '" + tmpl + "'"
	if _, err := s.DB().ExecContext(ctx, q); err != nil {
		t.Fatal(err)
	}
}

func childRun(c backend.Claimed, call, key string, size, index int) backend.NewRun {
	nr := planRun()
	nr.Key, nr.LibraryKey, nr.ParentLease, nr.MadeBy = key, true, c.Lease, c.Row.ID
	nr.Parent = &journal.Parent{Run: c.Row.ID, Size: size, Index: index, Identity: key,
		Address: journal.Address{Instance: c.Begun.Instance, Attempt: c.Begun.Attempt, Key: call}.String()}
	return nr
}

func putChildCall(t *testing.T, ctx context.Context, be *sqlstore.Backend, c backend.Claimed, call string, kind journal.Kind) {
	t.Helper()
	if err := be.Put(ctx, c.Row.ID, c.Lease, journal.Record{Key: call, ID: journal.SignalName(call), Kind: kind, Action: "plan",
		Status: journal.StatusWaiting, Attempt: c.Begun.Attempt}); err != nil {
		t.Fatal(err)
	}
}

func claimID(t *testing.T, ctx context.Context, be *sqlstore.Backend, ids ...workflow.RunID) map[workflow.RunID]backend.Claimed {
	t.Helper()
	cs, _, err := be.Claim(ctx, planClaim(100))
	if err != nil {
		t.Fatal(err)
	}
	out := map[workflow.RunID]backend.Claimed{}
	for _, c := range cs {
		out[c.Row.ID] = c
	}
	for _, id := range ids {
		if _, ok := out[id]; !ok {
			t.Fatalf("run %s was not claimed", id)
		}
	}
	return out
}

// claimed is what a claim answers, minus the parts that are the same by
// construction.
func claimed(cs []backend.Claimed) []any {
	out := make([]any, 0, len(cs))
	for _, c := range cs {
		c.Begun.Lease = journal.Lease{} // its token is random
		out = append(out, map[string]any{"row": norm(c.Row), "leased": c.Lease.Token != "", "body": c.Body, "begun": norm(c.Begun)})
	}
	return out
}

var doneSettle = journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)}
