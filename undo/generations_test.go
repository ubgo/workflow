package undo_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// A generation whose history is gone may have had effects, so undo refuses
// until a person names it; one that is kept and made no records is judged by
// its body's trace, which Skip names (design 4.18).
func TestUndoRefusesAGenerationItCannotSee(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge := act{name: "charge", keyed: true, book: b}
	var fl workflow.Flow[int, string]
	fl = workflow.Define("loop", func(ctx workflow.Ctx, n int) (string, error) {
		if n > 1 { // generation 1 makes no records
			return "", fl.ContinueAsNew(ctx, n-1)
		}
		return workflow.Do(ctx, "charge", charge, "o1")
	})
	run := func(id workflow.RunID) journal.InlineStore {
		store := newStore()
		if _, err := workflow.RunInline(ctx, fl, 2, workflow.Store(store), workflow.RunIDOf(id)); err != nil {
			t.Fatal(err)
		}
		return store
	}
	lost := forgetful{run("loop-1"), 1}
	_, err := undo.Run(ctx, lost, "loop-1", actions(t, charge))
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "g1 (") {
		t.Fatalf("a generation with no history: %v", err)
	}
	if len(b.list()) != 0 {
		t.Fatalf("undid %v after a refusal", b.list())
	}
	if res, err := undo.Run(ctx, lost, "loop-1", actions(t, charge), undo.Skip("g1")); err != nil || !slices.Equal(res.Undone, []string{"g2/charge#0"}) {
		t.Fatalf("with g1 skipped: %v %v", res, err)
	}
	if res, err := undo.Run(ctx, run("loop-2"), "loop-2", actions(t, charge), undo.Skip("g1/~body")); err != nil || !slices.Equal(res.Undone, []string{"g2/charge#0"}) {
		t.Fatalf("with g1 kept: %v %v", res, err)
	}
}

// Undo refuses a run whose pruned generation did something or started a
// child, naming it, until Skip does; one that did nothing is covered.
func TestUndoRefusesAPrunedGeneration(t *testing.T) {
	ctx := context.Background()
	var fl workflow.Flow[int, string]
	b := &book{}
	charge := act{name: "charge", keyed: true, book: b}
	fl = workflow.Define("loop", func(ctx workflow.Ctx, n int) (string, error) {
		out, err := workflow.Do(ctx, "charge", charge, strconv.Itoa(n))
		if err != nil || n == 1 {
			return out, err
		}
		return "", fl.ContinueAsNew(ctx, n-1)
	})
	for name, c := range map[string]struct {
		line    journal.PrunedStretch
		refused bool
	}{
		"an effect stood":    {journal.PrunedStretch{Stood: true}, true},
		"it started a child": {journal.PrunedStretch{Children: 1}, true},
		"it did nothing":     {journal.PrunedStretch{Took: true}, false},
	} {
		t.Run(name, func(t *testing.T) {
			*b = book{}
			mem := newStore()
			if _, err := workflow.RunInline(ctx, fl, 2, workflow.Store(mem), workflow.RunIDOf("loop-1")); err != nil {
				t.Fatal(err)
			}
			store := pruning{mem, "loop-1", c.line}
			var opts []undo.Option
			if c.refused {
				_, err := undo.Run(ctx, store, "loop-1", actions(t, charge))
				if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "g1 (generation 1 of run loop-1 was pruned") {
					t.Fatalf("a pruned generation: %v", err)
				}
				if len(b.list()) != 0 {
					t.Fatalf("undid %v after a refusal", b.list())
				}
				opts = append(opts, undo.Skip("g1"))
			}
			if res, err := undo.Run(ctx, store, "loop-1", actions(t, charge), opts...); err != nil || !slices.Equal(res.Undone, []string{"g2/charge#0"}) {
				t.Fatalf("undone %v: %v", res, err)
			}
		})
	}
}

// A child is not undone alone when the generation of its parent that started
// it was pruned: whether a compensation undid it already cannot be told.
func TestUndoOfAChildOfAPrunedGeneration(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge := act{name: "charge", keyed: true, book: b}
	child := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "charge", charge, in) })
	var fl workflow.Flow[int, string]
	fl = workflow.Define("months", func(ctx workflow.Ctx, n int) (string, error) {
		if n == 1 {
			return "", nil
		}
		if _, err := workflow.Call(ctx, "pay", child, "o1"); err != nil {
			return "", err
		}
		return "", fl.ContinueAsNew(ctx, n-1)
	})
	mem := newStore()
	if _, err := workflow.RunInline(ctx, fl, 2, workflow.Store(mem), workflow.RunIDOf("months-1")); err != nil {
		t.Fatal(err)
	}
	v, err := mem.View(ctx, "months-1")
	if err != nil || len(v.Past) != 1 || len(v.Past[0].Children) != 1 {
		t.Fatalf("set up: %+v %v", v.Past, err)
	}
	kid := v.Past[0].Children[0].Run
	if _, err := undo.Run(ctx, pruning{mem, "months-1", journal.PrunedStretch{Children: 1}}, kid, actions(t, charge)); !errors.Is(err, undo.ErrNotCovered) || len(b.list()) != 0 {
		t.Fatalf("under a pruned generation: %v, undone %v", err, b.list())
	}
	if res, err := undo.Run(ctx, mem, kid, actions(t, charge)); err != nil || !slices.Equal(res.Undone, []string{"charge#0"}) {
		t.Fatalf("with the parent's history kept: %v %v", res, err)
	}
}

// Each generation numbers its calls from 0, so undo names them as the run
// page does, "g<n>/charge#0": a Skip of one never skips the other.
func TestUndoNamesCallsByGeneration(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge := act{name: "charge", keyed: true, book: b}
	var fl workflow.Flow[int, string]
	fl = workflow.Define("loop", func(ctx workflow.Ctx, n int) (string, error) {
		out, err := workflow.Do(ctx, "charge", charge, strconv.Itoa(n))
		if err != nil || n == 1 {
			return out, err
		}
		return "", fl.ContinueAsNew(ctx, n-1)
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, 2, workflow.Store(store), workflow.RunIDOf("loop-1")); err != nil {
		t.Fatal(err)
	}
	_, err := undo.Run(ctx, store, "loop-1", nil, undo.Skip("charge#0"))
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "g1/charge#0") || !strings.Contains(err.Error(), "g2/charge#0") {
		t.Fatalf("a Skip of a name no generation has: %v", err)
	}
	res, err := undo.Run(ctx, store, "loop-1", actions(t, charge))
	if err != nil || !slices.Equal(res.Undone, []string{"g2/charge#0", "g1/charge#0"}) || len(b.list()) != 2 {
		t.Fatalf("undone %v (%v), book %v", res.Undone, err, b.list())
	}
}
