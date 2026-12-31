package enginetest_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// startedAgain is a run whose call started a child, which started n children that are
// done and a detached one that is still queued, and is done itself. The run was reset,
// and makes the call again: kid is the start of the same child that it sends now.
func startedAgain(t *testing.T, ctx context.Context, be *sqlstore.Backend, n int) (kid backend.NewRun, live workflow.RunID) {
	t.Helper()
	top := planRun()
	if _, err := be.Create(ctx, top); err != nil {
		t.Fatal(err)
	}
	settle := func(c backend.Claimed) {
		set := doneSettle
		set.Run = c.Row.ID
		if _, err := be.Settle(ctx, c.Lease, set); err != nil {
			t.Fatal(err)
		}
	}
	call := func() (backend.Claimed, backend.NewRun) {
		c := claimID(t, ctx, be, top.ID)[top.ID]
		putChildCall(t, ctx, be, c, "kid#0", journal.KindCall)
		return c, childRun(c, "kid#0", "kid-"+string(top.ID), 0, 0)
	}
	c, first := call()
	if _, err := be.Create(ctx, first); err != nil {
		t.Fatal(err)
	}
	k := claimID(t, ctx, be, first.ID)[first.ID]

	putChildCall(t, ctx, be, k, "loose#0", journal.KindCall)
	loose := childRun(k, "loose#0", "loose-"+string(top.ID), 0, 0)
	loose.Parent.Detached, loose.DueAt = true, time.Now().Add(time.Hour)
	putChildCall(t, ctx, be, k, "kids#0", journal.KindSpawn)
	kids := []backend.NewRun{loose}
	for i := range n {
		kids = append(kids, childRun(k, "kids#0", "part-"+string(top.ID)+"-"+strconv.Itoa(i), n, i))
	}
	if _, err := be.Create(ctx, kids...); err != nil {
		t.Fatal(err)
	}
	got := claimID(t, ctx, be)
	if len(got) != n {
		t.Fatalf("claimed %d children, want %d", len(got), n)
	}
	for _, part := range got {
		settle(part)
	}
	settle(k)
	settle(c)

	l, err := be.AcquireForOperator(ctx, top.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := be.Reset(ctx, top.ID, l, journal.ResetRequest{From: journal.FromStart}); err != nil {
		t.Fatal(err)
	}
	_, kid = call()
	return kid, loose.ID
}

// A child that starts again reads each child it had once, since what those did decides
// whether it may, and costs nothing more for one that ended. The one that is still to
// run, which its end had left alone, is cancelled.
func TestAStartAgainReadsEachEndedChildOnce(t *testing.T) {
	const few, many = 10, 60
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		loc := e.Loc(t)
		healthy := e.Open(t, loc)
		be := healthy.Backend()
		counted, n := countedStore(t, e, healthy, loc)
		cost := func(kids int) int64 {
			kid, live := startedAgain(t, ctx, be, kids)
			if _, err := counted.Now(ctx); err != nil { // the connection is open
				t.Fatal(err)
			}
			from := n.Load()
			cr, err := counted.Create(ctx, kid)
			took := n.Load() - from
			if err != nil || len(cr) != 1 {
				t.Fatalf("the call made again: %+v, %v", cr, err)
			}
			if r, err := be.Get(ctx, workflow.RunRef{ID: cr[0].ID}); err != nil || r.Attempt != 2 || r.Status != journal.RunQueued {
				t.Fatalf("the child is %s at attempt %d, %v; want queued at 2", r.Status, r.Attempt, err)
			}
			if r, err := be.Get(ctx, workflow.RunRef{ID: live}); err != nil || r.Status != journal.RunCancelled {
				t.Fatalf("the child that was still to run: %s, %v; want cancelled", r.Status, err)
			}
			return took
		}
		a, b := cost(few), cost(many)
		if b > a+many-few+5 {
			t.Fatalf("a start again took %d statements over %d ended children and %d over %d", a, few, b, many)
		}
	})
}
