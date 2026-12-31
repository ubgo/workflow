package enginetest_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// doublingParent is a parent whose children each give twice their index. It gives
// how many ended so, and fails when one did not.
func doublingParent() (parent, kid workflow.Flow[int, int]) {
	kid = workflow.Define("apart-kid", func(ctx workflow.Ctx, i int) (int, error) { return i * 2, nil })
	parent = workflow.Define("apart-parent", func(ctx workflow.Ctx, n int) (int, error) {
		g, err := workflow.Spawn(ctx, "kids", kid, firstInts(n))
		if err != nil {
			return 0, err
		}
		res, err := workflow.Wait(ctx, "all", g.Done())
		if err != nil {
			return 0, err
		}
		for _, c := range res.Children {
			if c.Status != workflow.StatusDone || c.Out != 2*c.Index {
				return 0, errors.New("a child ended wrong")
			}
		}
		return len(res.Children), nil
	})
	return parent, kid
}

// groupTables reads what the store keeps of the groups of one parent.
type groupTables struct {
	t      *testing.T
	ctx    context.Context
	db     *sql.DB
	e      enginetest.Engine
	loc    string
	parent workflow.RunID
}

// read reads columns of a group table over the parent's rows.
func (g groupTables) read(columns, table string, into ...any) {
	g.t.Helper()
	q := "SELECT " + columns + " FROM " + g.e.Table(g.loc, table) + " WHERE parent = '" + string(g.parent) + "'"
	if err := g.db.QueryRowContext(g.ctx, q).Scan(into...); err != nil {
		g.t.Fatal(err)
	}
}

// checkClosed fails unless there is one closed group of n children in parts full parts.
func (g groupTables) checkClosed(n, parts int) {
	g.t.Helper()
	var rows, size, filled, closed, ends, partRows, partSize, partEnded int
	g.read("COUNT(*), MAX(size), MAX(filled), MAX(closed)", "groups", &rows, &size, &filled, &closed)
	g.read("COUNT(*), COALESCE(SUM(size), 0), COALESCE(SUM(ended), 0)", "group_parts", &partRows, &partSize, &partEnded)
	g.read("COUNT(*)", "group_ends", &ends)
	if rows != 1 || size != n || filled != parts || closed != 1 || ends != n {
		g.t.Fatalf("group rows %d (size %d, full parts %d, closed %d), end rows %d; want one closed group of %d with %d full parts",
			rows, size, filled, closed, ends, n, parts)
	}
	if partRows != parts || partSize != n || partEnded != n {
		g.t.Fatalf("%d part rows for %d children with %d ends; want %d, %d and %d", partRows, partSize, partEnded, parts, n, n)
	}
}

// checkGone fails when a row of the parent's groups is left.
func (g groupTables) checkGone() {
	g.t.Helper()
	var rows, ends, partRows, partSize, partEnded int
	g.read("COUNT(*)", "groups", &rows)
	g.read("COUNT(*)", "group_ends", &ends)
	g.read("COUNT(*), COALESCE(SUM(size), 0), COALESCE(SUM(ended), 0)", "group_parts", &partRows, &partSize, &partEnded)
	if rows != 0 || ends != 0 || partRows != 0 {
		g.t.Fatalf("after the prune: %d group rows, %d part rows, %d end rows; want none", rows, partRows, ends)
	}
}

// TestGroupEndsKeptApart: a Spawn's children end into the
// group's own rows, not into the parent: the group's parts count every end,
// the group row counts every part full and is closed, one end row per child,
// the parent got Done once; and a prune of the parent removes its groups.
func TestGroupEndsKeptApart(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		const (
			n     = 200
			parts = 3 // one per 64 children
		)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := e.Open(t, loc)
		parent, kid := doublingParent()
		eng := engine.New(s.Backend(), engine.Poll(10*time.Millisecond))
		w := eng.Worker()
		if err := w.Register(parent, kid); err != nil {
			t.Fatal(err)
		}
		runWorker(t, ctx, w)
		h, err := parent.Start(ctx, eng, n)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := h.Result(ctx); err != nil || got != n {
			t.Fatalf("the parent saw %d children (%v), want %d", got, err, n)
		}
		groups := groupTables{t: t, ctx: ctx, db: s.DB(), e: e, loc: loc, parent: h.Ref().ID}
		groups.checkClosed(n, parts)
		if _, err := s.Backend().Prune(ctx, backend.PruneRequest{Before: time.Now().Add(time.Hour), N: 1000}); err != nil {
			t.Fatal(err)
		}
		groups.checkGone()
	})
}
