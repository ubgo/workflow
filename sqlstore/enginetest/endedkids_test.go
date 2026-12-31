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
	var n atomic.Int64
	return watchedStore(t, e, healthy, loc, &faults{every: func(string) { n.Add(1) }}), &n
}

// watchedStore opens the tables of loc a second time, over f.
func watchedStore(t *testing.T, e enginetest.Engine, healthy *sqlstore.Store, loc string, f *faults) *sqlstore.Backend {
	t.Helper()
	dsn := loc + "?_pragma=busy_timeout(20000)&_pragma=journal_mode(WAL)"
	if e.Name == "postgres" {
		dsn = os.Getenv(enginetest.EnvPostgres)
	}
	return openFaulty(t, e, healthy, dsn, loc, f).Backend()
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
		"reset": func(ctx context.Context, be *sqlstore.Backend, c backend.Claimed) error {
			failed := journal.Settlement{Run: c.Row.ID, Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}}
			if _, err := be.Settle(ctx, c.Lease, failed); err != nil {
				return err
			}
			l, err := be.AcquireForOperator(ctx, c.Row.ID)
			if err != nil {
				return err
			}
			_, err = be.Reset(ctx, c.Row.ID, l, journal.ResetRequest{From: journal.FromStart})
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
				may := int64(5)
				if what == "reset" { // it reads each child once, to judge what its work leaves behind, and locks and writes none
					may += many - few
				}
				if b > a+may {
					t.Fatalf("%s took %d statements over %d ended children and %d over %d", what, a, few, b, many)
				}
			})
		})
	}
}

// A run that went on as new very often ends with as many statements as another: what
// its old generations started, and had ended, is not read again.
func TestAnEndReadsNoOldGeneration(t *testing.T) {
	const few, many = 10, 60
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		healthy := e.Open(t, loc)
		be := healthy.Backend()
		counted, n := countedStore(t, e, healthy, loc)
		cost := func(generations int) int64 {
			p := planRun()
			if _, err := be.Create(ctx, p); err != nil {
				t.Fatal(err)
			}
			c := claimID(t, ctx, be, p.ID)[p.ID]
			for i := range generations {
				putChildCall(t, ctx, be, c, "kid#0", journal.KindCall)
				kid := childRun(c, "kid#0", "kid-"+string(p.ID)+"-"+strconv.Itoa(i), 0, 0)
				if _, err := be.Create(ctx, kid); err != nil {
					t.Fatal(err)
				}
				done, next := doneSettle, journal.Settlement{Run: p.ID, Status: journal.RunQueued,
					Continue: &journal.Continue{Input: []byte(`{}`), Codec: "json", Instance: journal.NewInstanceID()}}
				done.Run = kid.ID
				if _, err := be.Settle(ctx, claimID(t, ctx, be, kid.ID)[kid.ID].Lease, done); err != nil {
					t.Fatal(err)
				}
				if _, err := be.Settle(ctx, c.Lease, next); err != nil {
					t.Fatal(err)
				}
				c = claimID(t, ctx, be, p.ID)[p.ID]
			}
			if _, err := counted.Now(ctx); err != nil { // the connection is open
				t.Fatal(err)
			}
			from := n.Load()
			done := doneSettle
			done.Run = p.ID
			if _, err := counted.Settle(ctx, c.Lease, done); err != nil {
				t.Fatal(err)
			}
			return n.Load() - from
		}
		a, b := cost(few), cost(many)
		if b > a+5 {
			t.Fatalf("the end of a run took %d statements after %d generations and %d after %d", a, few, b, many)
		}
	})
}
