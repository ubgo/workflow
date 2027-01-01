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
// with card B. The parent's refund gave back B, so A is undo's to give back:
// a refund covers only the last attempt of the child.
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
	mem := newStore()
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

// Undo undoes what no compensation covers, passes over what was given back and
// refuses what nobody knows or may still happen, wherever it is.
func TestUndoFollowsWhatAWordSpeaksFor(t *testing.T) {
	// An order that calls pay, which calls card; each may have effects.
	type tree struct{ order, pay, card journal.View }
	past := func(v *journal.View, recs ...journal.Record) { // an attempt before the one v has
		v.Attempt = 2
		v.Past = append(v.Past, journal.Stretch{Instance: v.Instance, Generation: 1, Attempt: 1, Records: recs, Called: true, BodyKey: "b", BodyEnd: journal.BodyUnknown})
	}
	again := func(r journal.Record) journal.Record { r.Attempt = 2; return r }
	for name, c := range map[string]struct {
		refund string // what became of the order's compensation of pay; "" for none
		set    func(x *tree)
		called time.Time // when pay called card; zero: nobody saved it
		undone []string
		keys   []string // what a refusal with ErrNotCovered names
		misuse string   // part of a refusal with ErrMisuse
		untold bool     // the caller was told nothing of it, so its refund is not of it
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
		"a charge that may have happened, of a child that ended done all the same": {
			refund: "done",
			set: func(x *tree) {
				x.pay.Records = append(x.pay.Records, did("pay", "charge", "?", 1))
				x.pay.Status = journal.RunDone
			},
			keys: []string{"pay#0/charge#0"},
		},
		"an earlier attempt of the grandchild": {
			refund: "done",
			set: func(x *tree) {
				past(&x.card, did("card", "charge", "done", 1))
				x.card.Status, x.pay.Status = journal.RunDone, journal.RunDone
			},
			undone: []string{"pay#0/card#0/a1/charge#0"},
		},
		"an earlier attempt of a grandchild, below a child that failed": { // the refund may be of all that the child left
			refund: "done",
			set: func(x *tree) {
				past(&x.card, did("card", "charge", "done", 1))
				x.card.Status = journal.RunDone
			},
			keys: []string{"pay#0/card#0/a1/charge#0"},
		},
		"a grandchild that ended done and could not give it back itself, below a child that failed": {
			refund: "done",
			set: func(x *tree) {
				x.card.Records = append(x.card.Records, did("card", "charge", "done", 1), giveBack("card", "charge", "no", 2))
				x.card.Status = journal.RunDone
			},
			keys: []string{"pay#0/card#0/charge#0"},
		},
		"a charge of an older attempt, and a last attempt that was refused before it read its key": { // the refund may be of the last attempt alone
			refund: "done",
			set: func(x *tree) {
				past(&x.pay, did("pay", "charge", "done", 1))
				no := again(did("pay", "charge", "no", 2))
				no.KeyUse = journal.KeyUnread
				x.pay.Records = append(x.pay.Records, no)
			},
			keys: []string{"pay#0/a1/charge#0"},
		},
		"an earlier attempt of a grandchild that failed": { // its error named the charge
			refund: "done",
			set:    func(x *tree) { past(&x.card, did("card", "charge", "done", 1)) },
			keys:   []string{"pay#0/card#0/a1/charge#0"},
		},
		"an earlier attempt of a child that failed before it came there again": {
			refund: "done",
			set: func(x *tree) {
				past(&x.pay, did("pay", "charge", "done", 1))
				x.pay.Records = append(x.pay.Records, again(did("pay", "stock", "no", 2)))
			},
			keys: []string{"pay#0/a1/charge#0"},
		},
		"the same, and nothing was given back": {
			set: func(x *tree) {
				past(&x.pay, did("pay", "charge", "done", 1))
				x.pay.Records = append(x.pay.Records, again(did("pay", "stock", "no", 2)))
			},
			undone: []string{"pay#0/a1/charge#0"},
		},
		"an earlier attempt of a child that failed and charged another card": {
			refund: "done",
			set: func(x *tree) {
				past(&x.pay, did("pay", "cardA", "done", 1))
				x.pay.Records = append(x.pay.Records, again(did("pay", "cardB", "done", 2)))
			},
			keys: []string{"pay#0/a1/cardA#0"},
		},
		"a child that was refused its old charge, charged another card and ended done": {
			refund: "done",
			set: func(x *tree) {
				past(&x.pay, did("pay", "cardA", "done", 1))
				x.pay.Records = append(x.pay.Records, again(did("pay", "cardA", "no", 2)), again(did("pay", "cardB", "done", 3)))
				x.pay.Status = journal.RunDone
			},
			keys: []string{"pay#0/a1/cardA#0"},
		},
		"a generation before the one in which the child was reset": {
			refund: "done",
			set: func(x *tree) {
				x.pay.Past = []journal.Stretch{{Instance: "pay", Generation: 1, Attempt: 1, Records: []journal.Record{did("pay", "charge", "done", 1)}, Continued: true, Called: true},
					{Instance: "pay2", Generation: 2, Attempt: 1, Records: []journal.Record{did("pay2", "look", "no", 2)}, Called: true}}
				x.pay.Generation, x.pay.Attempt, x.pay.Instance, x.pay.Status = 2, 2, "pay2", journal.RunDone
			},
		},
		"an earlier attempt that may have charged": {
			untold: true, // the child ended done, and its last attempt did not come to it
			refund: "done",
			set: func(x *tree) {
				past(&x.pay, did("pay", "charge", "?", 1))
				x.pay.Status = journal.RunDone
			},
			keys: []string{"pay#0/a1/charge#0"},
		},
		"the same key again in the last attempt is one effect": {
			refund: "done",
			set: func(x *tree) {
				past(&x.pay, did("pay", "charge", "done", 1))
				x.pay.Records = append(x.pay.Records, again(did("pay", "charge", "done", 2)))
			},
		},
		"a charge that the last attempt was refused under its key": {
			refund: "done",
			set: func(x *tree) {
				past(&x.pay, did("pay", "charge", "done", 1))
				x.pay.Records = append(x.pay.Records, again(did("pay", "charge", "no", 2)))
			},
		},
		"the same, and nobody knows of the refund": {
			refund: "?",
			set: func(x *tree) {
				past(&x.pay, did("pay", "charge", "done", 1))
				x.pay.Records = append(x.pay.Records, again(did("pay", "charge", "no", 2)))
			},
			keys: []string{"pay#0/a1/charge#0"},
		},
		"a charge that the last attempt was refused under another key": {
			refund: "done",
			set: func(x *tree) {
				past(&x.pay, did("pay", "charge", "done", 1))
				x.pay.Declines = map[string]int{"pay/charge": 1}
				x.pay.Records = append(x.pay.Records, again(did("pay", "charge", "no", 2)))
				x.pay.Status = journal.RunDone
			},
			undone: []string{"pay#0/a1/charge#0"},
		},
		"the same, and the child failed": { // its error named the first charge
			refund: "done",
			set: func(x *tree) {
				past(&x.pay, did("pay", "charge", "done", 1))
				x.pay.Declines = map[string]int{"pay/charge": 1}
				x.pay.Records = append(x.pay.Records, again(did("pay", "charge", "no", 2)))
			},
			keys: []string{"pay#0/a1/charge#0"},
		},
		"a job that was refused under its key in its last attempt": {
			refund: "done",
			set: func(x *tree) {
				x.card.Past = []journal.Stretch{{Instance: "card", Generation: 1, Attempt: 1, BodyKey: "b", BodyEnd: journal.BodyDone, BodyKeyed: true}}
				x.card.Attempt, x.card.BodyKey, x.card.BodyEnd, x.card.BodyKeyed = 2, "b", journal.BodyNo, true
			},
		},
		"the same key twice in an ended generation": {
			refund: "done",
			set: func(x *tree) {
				two := journal.Stretch{Instance: "pay", Generation: 1, Attempt: 2, Records: []journal.Record{again(did("pay", "charge", "done", 2))}, Continued: true, Called: true}
				past(&x.pay, did("pay", "charge", "done", 1))
				x.pay.Past = append(x.pay.Past, two)
				x.pay.Generation, x.pay.Attempt, x.pay.Instance = 2, 2, "pay2"
			},
		},
		"a child that ended after the refund was made": {
			refund: "done",
			set: func(x *tree) {
				late := did("pay", "charge", "done", 1)
				late.Started = noon.Add(time.Second)
				x.pay.Records = append(x.pay.Records, late)
				x.pay.LastPass = noon.Add(time.Minute)
			},
			undone: []string{"pay#0/charge#0"},
		},
		"a child that charged before the refund and ended after it": { // its worker was found dead later, say
			refund: "done",
			set: func(x *tree) {
				early := did("pay", "charge", "done", 1)
				early.Started = noon.Add(-time.Second)
				x.pay.Records = append(x.pay.Records, early)
				x.pay.LastPass = noon.Add(time.Minute)
			},
			keys: []string{"pay#0/charge#0"},
		},
		"the same, and nobody saved when it charged": {
			refund: "done",
			set: func(x *tree) {
				x.pay.Records = append(x.pay.Records, did("pay", "charge", "done", 1))
				x.pay.LastPass = noon.Add(time.Minute)
			},
			keys: []string{"pay#0/charge#0"},
		},
		"a grandchild that ended before the refund, below a child that ended after it": {
			refund: "done",
			set: func(x *tree) {
				x.card.Records = append(x.card.Records, did("card", "charge", "done", 1))
				x.pay.LastPass = noon.Add(time.Minute)
			},
			keys: []string{"pay#0/card#0/charge#0"},
		},
		"a grandchild that was called after the refund": {
			refund: "done",
			set: func(x *tree) {
				x.pay.LastPass = noon.Add(time.Minute)
				x.card.Records = append(x.card.Records, did("card", "charge", "done", 1))
				x.card.LastPass = noon.Add(30 * time.Second)
			},
			called: noon.Add(time.Second),
			undone: []string{"pay#0/card#0/charge#0"},
		},
		"a child that ended done, and could not give one of two back itself": { // its result may have named that one
			refund: "done",
			set: func(x *tree) {
				x.pay.Records = append(x.pay.Records, did("pay", "cardA", "done", 1), giveBack("pay", "cardA", "no", 2), did("pay", "cardB", "done", 3))
				x.pay.Status = journal.RunDone
			},
			keys: []string{"pay#0/cardA#0"},
		},
		"a child that could not give it back, did it once more under the same key and ended done": { // its result named it
			refund: "done",
			set: func(x *tree) {
				past(&x.pay, did("pay", "charge", "done", 1), giveBack("pay", "charge", "no", 2))
				x.pay.Records = append(x.pay.Records, again(did("pay", "charge", "done", 3)))
				x.pay.Status = journal.RunDone
			},
		},
		"a child that failed, and could not give one of two back itself": { // its error named that one
			refund: "done",
			set: func(x *tree) {
				x.pay.Records = append(x.pay.Records, did("pay", "cardA", "done", 1), giveBack("pay", "cardA", "no", 2), did("pay", "cardB", "done", 3))
			},
			keys: []string{"pay#0/cardA#0"},
		},
		"a child that failed and could not give it back itself, and nobody else did": {
			set: func(x *tree) {
				x.pay.Records = append(x.pay.Records, did("pay", "cardA", "done", 1), giveBack("pay", "cardA", "no", 2))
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
		"a pruned generation of a child that ended done, which a refund may speak for": { // nobody can say whether all it did was answered
			refund: "done",
			set: func(x *tree) {
				x.card.Status = journal.RunDone
				x.card.Generation = 2
				x.card.Past = []journal.Stretch{{Instance: "card1", Generation: 1, Attempt: 1, Pruned: &journal.PrunedStretch{Stood: true}}}
			},
			keys: []string{"pay#0/card#0/g1"},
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
			x.pay.Records[len(x.pay.Records)-1].Started = c.called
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
				if c.refund == "done" && c.untold == strings.Contains(err.Error(), "may have given it back") {
					t.Errorf("the refund may be of it: %v; who looks at the provider reads: %v", !c.untold, err)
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
			} else if c.refund == "done" && c.misuse == "" && c.called.IsZero() &&
				!strings.Contains(err.Error(), "no longer kept, and refund-pay#0 may have given it back") {
				t.Errorf("a gone grandchild, and the refund is not named: %v", err)
			}
		})
	}
}

// The order gave its payment back, and the card below the payment is no longer kept. An undo of
// the payment alone does not see that refund, so it sends the person to the undo of the order,
// and not to the provider without a word of it.
func TestUndoOfAChildHearsOfARefundAboveItOfARunThatIsGone(t *testing.T) {
	for _, refund := range []string{"done", "?", "no", ""} {
		order, pay, card := ended("order"), ended("pay"), ended("card")
		calls(&pay, "card", &card, 9)
		calls(&order, "pay", &pay, 9)
		if refund != "" {
			order.Records = append(order.Records, giveBack("order", "pay", refund, 10))
		}
		_, err := undo.Plan(context.Background(), views{runs: map[journal.RunID]journal.View{"order": order, "pay": pay}}, "pay", nil)
		mayBeBack := refund == "done" || refund == "?"
		if mayBeBack && (!errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "which is no longer kept, and may or may not have worked: undo run order instead")) {
			t.Errorf("the refund is %q: %v", refund, err)
		}
		if !mayBeBack && !errors.Is(err, undo.ErrNotCovered) {
			t.Errorf("the refund is %q, so the card is asked about: %v", refund, err)
		}
	}
}
