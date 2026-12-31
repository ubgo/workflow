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

// planRun is a run of flow "plan" due now.
func planRun() backend.NewRun {
	return backend.NewRun{ID: journal.NewRunID(), Flow: "plan", Instance: journal.NewInstanceID(), Input: []byte(`{}`),
		InputFP: "sha256:plan", Codec: "json", KeyHash: "sha256", Version: 1}
}

// queuedRun is a queued run of flow f on version 1.
func queuedRun(flow, keyHash string) backend.NewRun {
	return backend.NewRun{ID: journal.NewRunID(), Flow: flow, Instance: journal.NewInstanceID(), Input: []byte(`{}`),
		InputFP: "sha256:r", Codec: "json", KeyHash: keyHash, Version: 1}
}

// queryRun is a queued run of flow "q", with labels.
func queryRun(labels map[string]string) backend.NewRun {
	return backend.NewRun{ID: journal.NewRunID(), Flow: "q", Instance: journal.NewInstanceID(), Input: []byte(`{}`), InputFP: "sha256:q",
		Codec: "json", KeyHash: "sha256", Version: 1, Labels: labels}
}

// oneAtATime is a run under a key that takes one run and refuses the next.
func oneAtATime() backend.NewRun {
	nr := planRun()
	nr.Limits = []journal.LimitKey{{Key: "reindex", Max: 1, SkipWhenFull: true}}
	return nr
}

// planClaim asks for up to n runs of flow "plan".
func planClaim(n int) backend.ClaimRequest {
	return backend.ClaimRequest{Node: "n1", Max: n, Lease: time.Minute, Holds: []string{"codec:json"}, LiveWithin: time.Minute,
		Flows: map[string]backend.ServedFlow{"plan": {Versions: []backend.ServedVersion{{Version: 1}}}}}
}

func claimOf(flow string, max int) backend.ClaimRequest {
	return backend.ClaimRequest{Node: "n", Max: max, Lease: time.Minute, Holds: []string{"codec:json"}, LiveWithin: time.Minute,
		Flows: map[string]backend.ServedFlow{flow: {Versions: []backend.ServedVersion{{Version: 1}}}}}
}

func frozenClaim(node string, n int, lease time.Duration) backend.ClaimRequest {
	req := planClaim(n)
	req.Node, req.Lease = node, lease
	return req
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
