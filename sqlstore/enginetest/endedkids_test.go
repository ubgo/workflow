package enginetest_test

import (
	"context"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// countedStore opens the tables of loc a second time, and counts the statements that
// go through it.
func countedStore(t *testing.T, e enginetest.Engine, healthy *sqlstore.Store, loc string) (*sqlstore.Backend, *atomic.Int64) {
	t.Helper()
	dsn := loc + "?_pragma=busy_timeout(20000)&_pragma=journal_mode(WAL)"
	if e.Name == "postgres" {
		dsn = os.Getenv(enginetest.EnvPostgres)
	}
	var n atomic.Int64
	f := &faults{every: func(string) { n.Add(1) }}
	return openFaulty(t, e, healthy, dsn, loc, f).Backend(), &n
}

// endedFamily is a parent whose pass still runs, whose first child is still queued, and
// whose n others are done.
func endedFamily(t *testing.T, ctx context.Context, be *sqlstore.Backend, n int) (backend.Claimed, workflow.RunID) {
	t.Helper()
	p := planRun()
	if _, err := be.Create(ctx, p); err != nil {
		t.Fatal(err)
	}
	c := claimID(t, ctx, be, p.ID)[p.ID]
	putChildCall(t, ctx, be, c, "kids#0", journal.KindSpawn)
	kids := make([]backend.NewRun, n+1)
	for i := range kids {
		kids[i] = childRun(c, "kids#0", "kid-"+string(p.ID)+"-"+strconv.Itoa(i), n+1, i)
	}
	kids[0].DueAt = time.Now().Add(time.Hour)
	if _, err := be.Create(ctx, kids...); err != nil {
		t.Fatal(err)
	}
	got := claimID(t, ctx, be)
	if len(got) != n {
		t.Fatalf("claimed %d children, want %d", len(got), n)
	}
	for id, k := range got {
		set := doneSettle
		set.Run = id
		if _, err := be.Settle(ctx, k.Lease, set); err != nil {
			t.Fatal(err)
		}
	}
	return c, kids[0].ID
}

// A run that ends, goes on as new or is cancelled has nothing to do with the children
// that ended before. When each of them cost a statement, a parent of very many could not
// end inside one lease. The one that is still to run is cancelled.
func TestAnEndReadsNoEndedChild(t *testing.T) {
	const few, many = 10, 60
	settle := func(set journal.Settlement) func(context.Context, *sqlstore.Backend, backend.Claimed) error {
		return func(ctx context.Context, be *sqlstore.Backend, c backend.Claimed) error {
			set.Run = c.Row.ID
			_, err := be.Settle(ctx, c.Lease, set)
			return err
		}
	}
	for what, end := range map[string]func(context.Context, *sqlstore.Backend, backend.Claimed) error{
		"done": settle(doneSettle),
		"continue": settle(journal.Settlement{Status: journal.RunQueued,
			Continue: &journal.Continue{Input: []byte(`{}`), Codec: "json", Instance: journal.NewInstanceID()}}),
		"cancel": func(ctx context.Context, be *sqlstore.Backend, c backend.Claimed) error {
			if _, err := be.Settle(ctx, c.Lease, journal.Settlement{Run: c.Row.ID, Abandon: true}); err != nil {
				return err
			}
			_, err := be.Cancel(ctx, c.Row.ID)
			return err
		},
	} {
		t.Run(what, func(t *testing.T) {
			enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				loc := e.Loc(t)
				healthy := e.Open(t, loc)
				counted, n := countedStore(t, e, healthy, loc)
				cost := func(kids int) int64 {
					c, live := endedFamily(t, ctx, healthy.Backend(), kids)
					if _, err := counted.Now(ctx); err != nil { // the connection is open
						t.Fatal(err)
					}
					from := n.Load()
					if err := end(ctx, counted, c); err != nil {
						t.Fatal(err)
					}
					took := n.Load() - from
					if r, err := healthy.Backend().Get(ctx, workflow.RunRef{ID: live}); err != nil || r.Status != journal.RunCancelled {
						t.Fatalf("the child that was still to run: %s, %v; want cancelled", r.Status, err)
					}
					return took
				}
				a, b := cost(few), cost(many)
				if b > a+5 {
					t.Fatalf("the end of a run took %d statements over %d ended children and %d over %d: one or more for each", a, few, b, many)
				}
			})
		})
	}
}
