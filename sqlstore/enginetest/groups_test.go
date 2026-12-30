package enginetest_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestGroupEndsKeptApart (design 6.13): a Spawn's children end into the
// group's own rows, not into the parent: the group's parts count every end,
// the group row counts every part full and is closed, one end row per child,
// the parent got Done once; and a prune of the parent removes its groups.
func TestGroupEndsKeptApart(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		const (
			n     = 200
			parts = 3 // one per 64 children
		)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := e.Open(t, loc)
		kid := workflow.Define("apart-kid", func(ctx workflow.Ctx, i int) (int, error) { return i * 2, nil })
		parent := workflow.Define("apart-parent", func(ctx workflow.Ctx, n int) (int, error) {
			ins := make([]int, n)
			for i := range ins {
				ins[i] = i
			}
			g, err := workflow.Spawn(ctx, "kids", kid, ins)
			if err != nil {
				return 0, err
			}
			res, err := workflow.Wait(ctx, "all", g.Done())
			if err != nil {
				return 0, err
			}
			sum := 0
			for _, c := range res.Children {
				if c.Status != workflow.StatusDone || c.Out != 2*c.Index {
					return 0, errors.New("a child ended wrong")
				}
				sum++
			}
			return sum, nil
		})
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
		db := s.DB()
		var size, filled, closed, rows, ends, partRows, partSize, partEnded int
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*), MAX(size), MAX(filled), MAX(closed) FROM "+tableName(e, loc, "groups")+" WHERE parent = '"+string(h.Ref().ID)+"'").
			Scan(&rows, &size, &filled, &closed); err != nil {
			t.Fatal(err)
		}
		countParts := func() {
			t.Helper()
			if err := db.QueryRowContext(ctx, "SELECT COUNT(*), COALESCE(SUM(size), 0), COALESCE(SUM(ended), 0) FROM "+tableName(e, loc, "group_parts")+" WHERE parent = '"+string(h.Ref().ID)+"'").
				Scan(&partRows, &partSize, &partEnded); err != nil {
				t.Fatal(err)
			}
		}
		countParts()
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+tableName(e, loc, "group_ends")+" WHERE parent = '"+string(h.Ref().ID)+"'").Scan(&ends); err != nil {
			t.Fatal(err)
		}
		if rows != 1 || size != n || filled != parts || closed != 1 || ends != n {
			t.Fatalf("group rows %d (size %d, full parts %d, closed %d), end rows %d; want one closed group of %d with %d full parts", rows, size, filled, closed, ends, n, parts)
		}
		if partRows != parts || partSize != n || partEnded != n {
			t.Fatalf("%d part rows for %d children with %d ends; want %d, %d and %d", partRows, partSize, partEnded, parts, n, n)
		}
		if _, err := s.Backend().Prune(ctx, backend.PruneRequest{Before: time.Now().Add(time.Hour), N: 1000}); err != nil {
			t.Fatal(err)
		}
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+tableName(e, loc, "groups")+" WHERE parent = '"+string(h.Ref().ID)+"'").Scan(&rows); err != nil {
			t.Fatal(err)
		}
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+tableName(e, loc, "group_ends")+" WHERE parent = '"+string(h.Ref().ID)+"'").Scan(&ends); err != nil {
			t.Fatal(err)
		}
		countParts()
		if rows != 0 || ends != 0 || partRows != 0 {
			t.Fatalf("after the prune: %d group rows, %d part rows, %d end rows; want none", rows, partRows, ends)
		}
	})
}
