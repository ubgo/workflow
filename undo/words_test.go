package undo_test

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// The child charged card A in its first attempt and failed; reset, it paid
// with card B. The parent's refund gave back B, so A is undo's to give back
// (design 4.7, "What a word speaks for").
func TestUndoGivesBackWhatARefundDoesNotSpeakFor(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge, refund := act{name: "charge", keyed: true, book: b}, act{name: "refund", keyed: true}
	first := true
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		if first {
			if _, err := workflow.Do(ctx, "cardA", charge, "A"); err != nil {
				return "", err
			}
			return "", workflow.Permanent(errors.New("reply lost"))
		}
		return workflow.Do(ctx, "cardB", charge, "B")
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Call(ctx, "pay", pay, in); err != nil {
			return "", err
		}
		ref, _ := workflow.LastCall(ctx)
		_, err := workflow.Do(workflow.Compensating(ctx, ref), "refund", refund, in)
		return "", errors.Join(err, workflow.Permanent(errors.New("no carrier")))
	})
	mem := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(mem), workflow.RunIDOf("o")); err == nil {
		t.Fatal("the first attempt did not fail")
	}
	first = false
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(mem), workflow.RunIDOf("o"), workflow.ResetFrom("pay#0")); err == nil || !strings.Contains(err.Error(), "no carrier") {
		t.Fatalf("after the reset: %v", err)
	}
	v, err := mem.View(ctx, "o")
	if err != nil || len(v.Children) != 1 {
		t.Fatalf("children %v %v", v.Children, err)
	}
	// Alone, the child would be told to undo B a second time.
	if _, err := undo.Run(ctx, mem, v.Children[0].Run, actions(t, charge)); !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "undo run o instead") {
		t.Fatalf("the child alone: %v", err)
	}
	res, err := undo.Run(ctx, mem, "o", actions(t, charge))
	if err != nil || !slices.Equal(res.Undone, []string{"pay#0/a1/cardA#0"}) || len(b.list()) != 1 || !strings.Contains(b.list()[0], "A") {
		t.Fatalf("undone %v (%v), book %v: want card A alone", res.Undone, err, b.list())
	}
}

// views is a store of runs as written down here: Plan reads nothing else.
type views struct {
	journal.InlineStore
	runs map[journal.RunID]journal.View
}

func (s views) View(_ context.Context, run journal.RunID) (journal.View, error) {
	v, ok := s.runs[run]
	if !ok {
		return v, journal.ErrNotFound
	}
	return v, nil
}

var noon = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)

// did is a call of a run: how it ended is the status, "?" for a try that may
// have happened.
func did(run, id, status string, seq int64) journal.Record {
	r := journal.Record{Key: id + "#0", ID: id, Kind: journal.KindDo, Action: "charge", Request: run + "/" + id, Keyed: true, Attempt: 1, Seq: seq,
		Status: journal.StatusDone, Definite: true, Input: []byte(`"x"`), Output: []byte(`"x"`)}
	switch status {
	case "?":
		r.Status, r.Definite, r.Tries = journal.StatusFailed, false, 1
	case "no":
		r.Status, r.Tries = journal.StatusFailed, 1
	}
	return r
}

// giveBack is a compensation of the call named of, first made at noon.
func giveBack(run, of, status string, seq int64) journal.Record {
	r := did(run, "refund-"+of, status, seq)
	r.Action, r.Compensates, r.Started = "refund", of+"#0", noon
	return r
}

// ended is a run whose last pass ended before noon.
func ended(id string, recs ...journal.Record) journal.View {
	return journal.View{Run: journal.RunID(id), Flow: id, Status: journal.RunFailed, Instance: id, Generation: 1, Attempt: 1, Records: recs, LastPass: noon.Add(-time.Minute)}
}

// calls makes child the child of v's call id.
func calls(v *journal.View, id string, child *journal.View, seq int64) {
	r := did(string(v.Run), id, "done", seq)
	r.Kind, r.Action, r.Child = journal.KindCall, "", string(child.Run)
	v.Records = append(v.Records, r)
	v.Children = append(v.Children, journal.ChildLink{Run: child.Run, Record: r.Key, Identity: r.Request})
	child.Parent = &journal.Parent{Run: v.Run}
}

// Undo undoes what no word speaks for, passes over what was given back and
// refuses what nobody knows or may still happen, wherever it is.
func TestUndoFollowsWhatAWordSpeaksFor(t *testing.T) {
	// An order that calls pay, which calls card; each may have effects.
	type tree struct{ order, pay, card journal.View }
	past := func(v *journal.View, recs ...journal.Record) { // an attempt before the one v has
		v.Attempt = 2
		v.Past = append(v.Past, journal.Stretch{Instance: v.Instance, Generation: 1, Attempt: 1, Records: recs, Called: true, BodyKey: "b", BodyEnd: journal.BodyUnknown})
	}
	for name, c := range map[string]struct {
		refund string // what became of the order's compensation of pay; "" for none
		set    func(x *tree)
		undone []string
		keys   []string // what a refusal with ErrNotCovered names
		misuse string   // part of a refusal with ErrMisuse
	}{
		"no refund": {
			set:    func(x *tree) { x.card.Records = append(x.card.Records, did("card", "charge", "done", 1)) },
			undone: []string{"pay#0/card#0/charge#0"},
		},
		"a refund speaks for the last attempt below, at any depth": {
			refund: "done",
			set: func(x *tree) {
				x.pay.Records = append(x.pay.Records, did("pay", "charge", "done", 1))
				x.card.Records = append(x.card.Records, did("card", "charge", "done", 1))
			},
		},
		"a refund that said no speaks for nothing": {
			refund: "no",
			set:    func(x *tree) { x.pay.Records = append(x.pay.Records, did("pay", "charge", "done", 1)) },
			undone: []string{"pay#0/charge#0"},
		},
		"a refund nobody knows of": {
			refund: "?",
			set: func(x *tree) {
				x.pay.Records = append(x.pay.Records, did("pay", "charge", "done", 1))
				x.card.Records = append(x.card.Records, did("card", "charge", "done", 1))
			},
			keys: []string{"pay#0/card#0/charge#0", "pay#0/charge#0"},
		},
		"a refund covers a charge that may have happened": {
			refund: "done",
			set:    func(x *tree) { x.pay.Records = append(x.pay.Records, did("pay", "charge", "?", 1)) },
		},
		"an earlier attempt of the grandchild": {
			refund: "done",
			set:    func(x *tree) { past(&x.card, did("card", "charge", "done", 1)) },
			undone: []string{"pay#0/card#0/a1/charge#0"},
		},
		"an earlier attempt that may have charged": {
			refund: "done",
			set:    func(x *tree) { past(&x.pay, did("pay", "charge", "?", 1)) },
			keys:   []string{"pay#0/a1/charge#0"},
		},
		"the same key again in the last attempt is one effect": {
			refund: "done",
			set: func(x *tree) {
				past(&x.pay, did("pay", "charge", "done", 1))
				x.pay.Records = append(x.pay.Records, did("pay", "charge", "done", 2))
			},
		},
		"the same key twice in an ended generation": {
			refund: "done",
			set: func(x *tree) {
				two := journal.Stretch{Instance: "pay", Generation: 1, Attempt: 2, Records: []journal.Record{did("pay", "charge", "done", 2)}, Continued: true, Called: true}
				past(&x.pay, did("pay", "charge", "done", 1))
				x.pay.Past = append(x.pay.Past, two)
				x.pay.Generation, x.pay.Attempt, x.pay.Instance = 2, 2, "pay2"
			},
		},
		"charged again under a new key after the child gave it back itself": {
			set: func(x *tree) {
				past(&x.pay, did("pay", "charge", "done", 1), giveBack("pay", "charge", "done", 2))
				x.pay.Records = append(x.pay.Records, did("pay", "charge", "done", 3))
				x.pay.Declines = map[string]int{"pay/charge": 1}
			},
			undone: []string{"pay#0/charge#0"},
		},
		"a child that ended after the refund was made": {
			refund: "done",
			set: func(x *tree) {
				x.pay.Records = append(x.pay.Records, did("pay", "charge", "done", 1))
				x.pay.LastPass = noon.Add(time.Minute)
			},
			undone: []string{"pay#0/charge#0"},
		},
		"the child tried to give it back itself and could not": {
			refund: "done",
			set: func(x *tree) {
				x.pay.Records = append(x.pay.Records, did("pay", "cardA", "done", 1), giveBack("pay", "cardA", "no", 2), did("pay", "cardB", "done", 3))
			},
			undone: []string{"pay#0/cardA#0"},
		},
		"the child's own refund is the one nobody knows of": {
			refund: "done",
			set: func(x *tree) {
				x.pay.Records = append(x.pay.Records, did("pay", "charge", "done", 1), giveBack("pay", "charge", "?", 2))
			},
			keys: []string{"pay#0/charge#0"},
		},
		"a child that still runs": {
			refund: "done",
			set:    func(x *tree) { x.pay.Status = journal.RunRunning },
			misuse: "child run pay (pay#0) is running",
		},
		"a job a refund speaks for": {
			refund: "done",
			set:    func(x *tree) { x.card.BodyKey, x.card.BodyEnd = "b", journal.BodyDone },
		},
		"a job no word speaks for": {
			set:  func(x *tree) { x.card.BodyKey, x.card.BodyEnd = "b", journal.BodyDone },
			keys: []string{"pay#0/card#0/~body"},
		},
		"a pruned generation a refund speaks for": {
			refund: "done",
			set: func(x *tree) {
				x.card.Generation = 2
				x.card.Past = []journal.Stretch{{Instance: "card1", Generation: 1, Attempt: 1, Pruned: &journal.PrunedStretch{Stood: true}}}
			},
		},
		"a pruned generation no word speaks for": {
			set: func(x *tree) {
				x.card.Generation = 2
				x.card.Past = []journal.Stretch{{Instance: "card1", Generation: 1, Attempt: 1, Pruned: &journal.PrunedStretch{Stood: true}}}
			},
			keys: []string{"pay#0/card#0/g1"},
		},
		"a pruned generation that had started a child": {
			refund: "done",
			set: func(x *tree) {
				x.card.Generation = 2
				x.card.Past = []journal.Stretch{{Instance: "card1", Generation: 1, Attempt: 1, Pruned: &journal.PrunedStretch{Stood: true, Children: 1}}}
			},
			keys: []string{"pay#0/card#0/g1"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			x := tree{ended("order"), ended("pay"), ended("card")}
			c.set(&x)
			calls(&x.pay, "card", &x.card, 9)
			calls(&x.order, "pay", &x.pay, 9)
			if c.refund != "" {
				r := giveBack("order", "pay", c.refund, 10)
				x.order.Records = append(x.order.Records, r)
			}
			store := views{runs: map[journal.RunID]journal.View{"order": x.order, "pay": x.pay, "card": x.card}}
			plan, err := undo.Plan(context.Background(), store, "order", actions(t, act{name: "charge", keyed: true, book: &book{}}))
			var nc *undo.NotCoveredError
			switch {
			case c.misuse != "":
				if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), c.misuse) {
					t.Fatalf("got %v, want a refusal with %q", err, c.misuse)
				}
			case len(c.keys) > 0:
				if !errors.As(err, &nc) || !slices.Equal(nc.Keys, c.keys) {
					t.Fatalf("got %v, want a refusal that names %v", err, c.keys)
				}
			default:
				var got []string
				for _, e := range plan.Effects {
					got = append(got, e.Key)
				}
				if err != nil || !slices.Equal(got, c.undone) {
					t.Fatalf("would undo %v (%v), want %v", got, err, c.undone)
				}
			}
			if c.refund == "" {
				return
			}
			// A gone child is refused also below a refund.
			gone := maps.Clone(store.runs)
			delete(gone, "card")
			if _, err := undo.Plan(context.Background(), views{runs: gone}, "order", nil); c.misuse == "" && (!errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "child run card is no longer kept")) {
				t.Fatalf("a gone grandchild: %v", err)
			}
		})
	}
}

// A run that a compensating Call started is the compensation: it is not undone
// alone either.
func TestUndoRefusesACompensatingRunAlone(t *testing.T) {
	order, back := ended("order", did("order", "charge", "done", 1)), ended("back", did("back", "charge", "done", 1))
	calls(&order, "back", &back, 2)
	order.Records[1].Compensates = "charge#0"
	_, err := undo.Plan(context.Background(), views{runs: map[journal.RunID]journal.View{"order": order, "back": back}}, "back", actions(t, act{name: "charge", keyed: true, book: &book{}}))
	if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "under a compensation run order made at back#0") {
		t.Fatalf("got %v", err)
	}
}
