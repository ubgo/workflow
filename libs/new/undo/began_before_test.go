package undo_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// An undo of the charge began, and then undo cannot go on with it: its action is not passed, as by
// an app whose settings for refunds are gone, or its payload is closed. Who is sent to give the
// charge back by hand hears first what came of that undo, or the money goes back twice.
func TestEveryRefusalSaysWhatCameOfAnUndoThatBegan(t *testing.T) {
	const unknown, stopped = "nobody knows whether that gave it back", "its undo run was cancelled before it gave this back"
	for name, c := range map[string]struct {
		ends   error // of the Undo; nil: none was made
		cancel bool  // the undo run is cancelled after that
		says   string
	}{
		"no undo":                {nil, false, ""},
		"an undo with no answer": {errors.New("no answer"), false, unknown},
		"an undo that was no":    {workflow.Permanent(errors.New("no")), false, ""},
		"an undo that was ended": {errors.New("no answer"), true, stopped},
	} {
		for _, closed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, closed %v", name, closed), func(t *testing.T) {
				ctx, open := context.Background(), (func() error)(nil)
				charge := act{name: "charge", keyed: true, book: &book{}, undoFail: func() error { return c.ends }}
				plain := newStore()
				store := journal.WithCodec(plain, askingCodec{open: &open})
				fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "charge", charge, in) })
				if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err != nil {
					t.Fatalf("setting: %v", err)
				}
				if c.ends != nil {
					if res, err := undo.Run(ctx, store, "order-1", actions(t, charge)); err == nil || len(res.Undone) != 0 {
						t.Fatalf("setting: the undo ended with %+v, %v", res, err)
					}
				}
				if c.cancel {
					p, err := undo.Plan(ctx, store, "order-1", actions(t, charge))
					if err != nil || len(p.Effects) != 1 {
						t.Fatalf("setting: %+v, %v", p, err)
					}
					if err := cancelRun(ctx, plain, p.Effects[0].Undo.ID); err != nil {
						t.Fatalf("setting: %v", err)
					}
				}
				var with []undo.Action
				if closed {
					with, open = actions(t, charge), func() error { return serviceAway{} }
				}
				p, err := undo.Plan(ctx, store, "order-1", with)
				if err == nil || len(p.NotCovered) != 1 {
					t.Fatalf("setting: %+v, %v", p, err)
				}
				why := p.NotCovered[0].Why
				if began := strings.Contains(why, "an undo of it began"); began != (c.says != "") || !strings.Contains(why, c.says) {
					t.Errorf("the refusal has to say %q of the undo: %s", c.says, why)
				}
			})
		}
	}
}

// The run of a child is gone, and nobody can say what it did. An undo that gave back something of
// it is named, and one that passed it over is not, nor one of the child that it took the place of.
func TestTheRefusalOverAGoneChildTellsOfAnUndo(t *testing.T) {
	const pay = "order/pay"
	for name, c := range map[string]struct {
		undone journal.UndoneCall
		no     int // how often the request had a clear no or a new key before this child
		says   bool
	}{
		"none":                         {},
		"of this child":                {undone: journal.UndoneCall{Identity: pay, Key: pay}, says: true},
		"of a child that nobody noted": {undone: journal.UndoneCall{Identity: pay}, no: 1, says: true},
		"of another call":              {undone: journal.UndoneCall{Identity: "order/other", Key: "order/other"}},
		"of the child before it":       {undone: journal.UndoneCall{Identity: pay, Key: pay}, no: 1},
		"of the child with a new key":  {undone: journal.UndoneCall{Identity: pay, Key: journal.WithDecline(pay, 1)}, no: 1, says: true},
	} {
		order, child := ended("order"), ended("pay")
		calls(&order, "pay", &child, 1)
		order.Attempt = 2
		order.Attempts = []journal.AttemptEnd{{N: 1, From: "pay#0", Status: journal.RunFailed}}
		if c.no > 0 {
			order.Declines = map[string]int{pay: c.no}
		}
		if c.undone.Identity != "" {
			order.Undone = &journal.UndoMark{Whole: true, Calls: []journal.UndoneCall{c.undone}}
		}
		_, err := undo.Plan(context.Background(), views{runs: map[journal.RunID]journal.View{"order": order}}, "order", nil)
		if err == nil || !strings.Contains(err.Error(), "is no longer kept") {
			t.Fatalf("setting, %s: %v", name, err)
		}
		if got := strings.Contains(err.Error(), "an undo of this run began before"); got != c.says {
			t.Errorf("an undo %s: %v, want it told: %v", name, err, c.says)
		}
	}
}

// A card was refused, and the flow paid in a child instead. Undo gave that back. The plan of the
// reset that makes the child anew says that the call stands beside the card: it has to say that an
// undo began, for a child of a Spawn as for one of a Call.
func TestThePlanSaysOfASpawnThatAnUndoBegan(t *testing.T) {
	for _, by := range []string{"Call", "Spawn"} {
		t.Run(by, func(t *testing.T) {
			ctx, store := context.Background(), newStore()
			first := act{name: "first", keyed: true, fail: func(string) error { return workflow.Permanent(errors.New("refused")) }}
			second := act{name: "second", keyed: true, book: &book{}}
			pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
				return workflow.Do(ctx, "card2", sendsKey{second}, in)
			})
			order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := workflow.Do(ctx, "card", sendsKey{first}, in); err == nil {
					return "paid", nil
				}
				if by == "Call" {
					if _, err := workflow.Call(ctx, "pay", pay, in); err != nil {
						return "", err
					}
				} else {
					g, err := workflow.Spawn(ctx, "pay", pay, []string{in})
					if err != nil {
						return "", err
					}
					if _, err := workflow.Wait(ctx, "paid", g.Done()); err != nil {
						return "", err
					}
				}
				return "", errors.New("no driver")
			})
			if _, err := workflow.RunInline(ctx, order, "10", workflow.Store(store), workflow.RunIDOf("o")); err == nil || !strings.Contains(err.Error(), "no driver") {
				t.Fatalf("setting: the order ended with %v", err)
			}
			if res, err := undo.Run(ctx, store, "o", actions(t, second)); err != nil || len(res.Undone) != 1 {
				t.Fatalf("setting: undone %v, %v", res.Undone, err)
			}
			v, err := store.View(ctx, "o")
			if err != nil {
				t.Fatal(err)
			}
			read := func(run journal.RunID) (journal.View, error) { return store.View(ctx, run) }
			p, err := journal.PlanReset(v, journal.ResetRequest{From: "card#0", NextKey: []string{"pay#0"}}, read)
			if err != nil {
				t.Fatalf("setting: %v", err)
			}
			found := false
			for _, n := range p.Notes {
				if !strings.Contains(n, "stands beside it") || !strings.Contains(n, "pay#0") {
					continue
				}
				if found = true; !strings.Contains(n, "undo") {
					t.Errorf("the payment was given back, and the plan says %q", n)
				}
			}
			if !found {
				t.Errorf("setting: no note names pay#0: %q", p.Notes)
			}
		})
	}
}

// What a prune left of a generation is a line. Attempt 1 was undone, a reset began attempt 2, and
// then the generation was pruned: undo says that an undo began, and Standings has to say it too,
// since a refused reset and its ways on are written from that.
func TestStandingsSaysOfAPrunedGenerationThatAnUndoBegan(t *testing.T) {
	mark := &journal.UndoMark{Whole: true, Calls: []journal.UndoneCall{{Identity: "o/charge", Key: "o/charge"}}}
	line := func(attempt int) journal.Stretch {
		return journal.Stretch{Generation: 1, Attempt: attempt, Continued: attempt == 2, Pruned: &journal.PrunedStretch{Stood: true, Instance: "o"}}
	}
	o := ended("o")
	o.Instance, o.FirstInstance, o.Generation, o.Attempt = "o2", "o", 2, 2
	o.Attempts = []journal.AttemptEnd{{N: 1, From: "charge#0", Status: journal.RunFailed, Undone: mark}}
	o.Past = []journal.Stretch{line(1), line(2)}
	store := views{runs: map[journal.RunID]journal.View{"o": o}}
	p, err := undo.Plan(context.Background(), store, "o", nil)
	if !errors.Is(err, undo.ErrNotCovered) || len(p.NotCovered) != 2 {
		t.Fatalf("setting: %+v, %v", p, err)
	}
	says := map[int]bool{}
	for _, n := range p.NotCovered {
		attempt := 2
		if n.Key == "g1/a1" {
			attempt = 1
		}
		says[attempt] = strings.Contains(n.Why, "an undo of this run began")
	}
	if !says[1] || says[2] {
		t.Fatalf("setting: undo says it of %v, want attempt 1 alone", says)
	}
	read := func(run journal.RunID) (journal.View, error) { return store.View(context.Background(), run) }
	seen := 0
	if err := journal.Standings(read, "o", func(s journal.Standing) error {
		if seen++; s.UndoBegan != says[s.Attempt] {
			t.Errorf("generation 1 of attempt %d: undo says that an undo began: %v, Standings: %v", s.Attempt, says[s.Attempt], s.UndoBegan)
		}
		return nil
	}); err != nil || seen != 2 {
		t.Fatalf("setting: %d things stand, %v", seen, err)
	}
}

// Only a run at work is pruned, and only a stopped one is undone, so an undo of the attempt that
// stands now never saw what was pruned before it. The plan must not say that it may have given
// that back. Of a mark that has only the key of a call nobody can tell which generation it means.
func TestAnUndoAfterThePruneGaveNothingOfItBack(t *testing.T) {
	for identity, says := range map[string]bool{"o2/charge": false, "o/charge": true, "charge#0": true} {
		o := ended("o")
		o.Instance, o.FirstInstance, o.Generation = "o2", "o", 2
		o.Past = []journal.Stretch{{Generation: 1, Attempt: 1, Continued: true, Pruned: &journal.PrunedStretch{Stood: true, Instance: "o"}}}
		o.Undone = &journal.UndoMark{Whole: true, Calls: []journal.UndoneCall{{Identity: identity, Key: identity}}}
		p, err := undo.Plan(context.Background(), views{runs: map[journal.RunID]journal.View{"o": o}}, "o", nil)
		if !errors.Is(err, undo.ErrNotCovered) || len(p.NotCovered) != 1 || p.NotCovered[0].Key != "g1" {
			t.Fatalf("setting: %+v, %v", p, err)
		}
		if why := p.NotCovered[0].Why; strings.Contains(why, "may have given back") != says {
			t.Errorf("an undo of %s, want it told: %v; the plan says %s", identity, says, why)
		}
	}
}
