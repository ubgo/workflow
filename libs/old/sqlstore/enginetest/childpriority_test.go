package enginetest_test

import (
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestAChildHasThePriorityOfItsParent: on SQL as on memory, for Call and for Spawn. The one
// worker takes the child of the express order before the plain orders that were due first.
func TestAChildHasThePriorityOfItsParent(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := limited(t, time.Minute)
		s := e.Open(t, e.Loc(t))
		eng := engine.New(s.Backend(), engine.Poll(20*time.Millisecond), engine.Node("prio"))
		var (
			mu    sync.Mutex
			order []string
		)
		label := workflow.Define("prio-label", func(_ workflow.Ctx, id string) (string, error) {
			mu.Lock()
			defer mu.Unlock()
			order = append(order, id)
			return id, nil
		})
		parcel := workflow.Define("prio-parcel", func(ctx workflow.Ctx, id string) (string, error) {
			if _, err := workflow.Call(ctx, "label", label, id); err != nil {
				return "", err
			}
			g, err := workflow.Spawn(ctx, "copies", label, []string{id + " copy"})
			if err != nil {
				return "", err
			}
			_, err = workflow.Wait(ctx, "copied", g.Done())
			return id, err
		})
		var last workflow.Handle[string]
		for _, p := range []struct {
			id       string
			priority int
		}{{"plain 1", 0}, {"plain 2", 0}, {"express", 5}} {
			h, err := parcel.Start(ctx, eng, p.id, workflow.Priority(p.priority))
			if err != nil {
				t.Fatal(err)
			}
			if p.priority == 0 {
				last = h
			}
		}
		w := eng.Worker(engine.Slots(1))
		if err := w.Register(parcel, label); err != nil {
			t.Fatal(err)
		}
		runWorker(t, ctx, w)
		if _, err := last.Result(ctx); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		if want := []string{"express", "express copy"}; len(order) < 2 || !slices.Equal(order[:2], want) {
			t.Errorf("the labels were made in the order %q, want %q first", order, want)
		}
	})
}
