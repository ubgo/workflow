package enginetest_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestGroupEndsKeptApart (design 6.13): a Spawn's children end into the
// group's own rows, not into the parent: the group row counts every end and
// is closed, one end row per child, the parent got Done once; and a prune of
// the parent removes its groups.
func TestGroupEndsKeptApart(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		const n = 40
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
		var size, ended, closed, rows, ends int
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*), MAX(size), MAX(ended), MAX(closed) FROM "+tableName(e, loc, "groups")+" WHERE parent = '"+string(h.Ref().ID)+"'").
			Scan(&rows, &size, &ended, &closed); err != nil {
			t.Fatal(err)
		}
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+tableName(e, loc, "group_ends")+" WHERE parent = '"+string(h.Ref().ID)+"'").Scan(&ends); err != nil {
			t.Fatal(err)
		}
		if rows != 1 || size != n || ended != n || closed != 1 || ends != n {
			t.Fatalf("group rows %d (size %d, ended %d, closed %d), end rows %d; want one closed group of %d with %d ends", rows, size, ended, closed, ends, n, n)
		}
		if _, err := s.Backend().Prune(ctx, time.Now().Add(time.Hour), 1000); err != nil {
			t.Fatal(err)
		}
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+tableName(e, loc, "groups")+" WHERE parent = '"+string(h.Ref().ID)+"'").Scan(&rows); err != nil {
			t.Fatal(err)
		}
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+tableName(e, loc, "group_ends")+" WHERE parent = '"+string(h.Ref().ID)+"'").Scan(&ends); err != nil {
			t.Fatal(err)
		}
		if rows != 0 || ends != 0 {
			t.Fatalf("after the prune: %d group rows, %d end rows; want none", rows, ends)
		}
	})
}
