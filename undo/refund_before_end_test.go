package undo_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// asksAbout is what a plan refuses over, by name, nil for nothing.
func asksAbout(t *testing.T, err error) []string {
	t.Helper()
	var nc *undo.NotCoveredError
	if err != nil && !errors.As(err, &nc) {
		t.Fatalf("setting: %v", err)
	}
	if nc == nil {
		return nil
	}
	return nc.Keys
}

func keysOf(p undo.Preview) (out []string) {
	for _, e := range p.Effects {
		out = append(out, e.Key)
	}
	return out
}

// The order's call of pay timed out, and the order gave pay#0 back at noon. The charge was
// made long before. When pay had stopped by noon, the refund was for all that it did. When
// it stopped only later, as asked, or its worker was found dead later, nobody can say what
// the refund had seen: undo asks, and never gives the charge back a second time unasked.
func TestARefundAfterATimeoutOfAChildThatStoppedLater(t *testing.T) {
	for name, c := range map[string]struct {
		stopped time.Duration // after noon
		asks    []string
	}{
		"stopped before the refund": {-time.Minute, nil},
		"stopped after the refund":  {time.Minute, []string{"pay#0/charge#0"}},
	} {
		order, pay := ended("order"), ended("pay")
		charge := did("pay", "charge", "done", 1)
		charge.Started, charge.Ended = noon.Add(-time.Hour), noon.Add(-59*time.Minute)
		pay.Records = append(pay.Records, charge)
		pay.Status, pay.LastPass = journal.RunCancelled, noon.Add(c.stopped)
		calls(&order, "pay", &pay, 1)
		call := &order.Records[0]
		call.Status, call.Definite, call.Output = journal.StatusFailed, false, nil
		call.Started, call.Ended = noon.Add(-time.Hour), noon.Add(-time.Second)
		order.Records = append(order.Records, giveBack("order", "pay", "done", 2))
		order.LastPass = noon.Add(time.Second)
		store := views{runs: map[journal.RunID]journal.View{"order": order, "pay": pay}}
		does := actions(t, act{name: "charge", keyed: true, book: &book{}})

		p, err := undo.Plan(context.Background(), store, "order", does)
		if got := asksAbout(t, err); !slices.Equal(got, c.asks) || len(p.Effects) > 0 {
			t.Errorf("%s: would undo %v and asks about %v, want nothing undone and a question about %v", name, keysOf(p), got, c.asks)
		}
		if p, err := undo.Plan(context.Background(), store, "pay", does); !errors.Is(err, workflow.ErrMisuse) {
			t.Errorf("%s, the child alone: would undo %v (%v), want a refusal: the order gave it back, or may have", name, keysOf(p), err)
		}
	}
}

// Generation 1 of pay charged, and nobody knows what became of its own refund. The order
// gave pay#0 back. Undo asks, also when only the line of a pruned generation is left. Where
// nothing was in doubt it asks nothing, whether pay failed or ended done, once the line says so.
func TestAPruneSettlesNoDoubtForUndo(t *testing.T) {
	line := func(p journal.PrunedStretch) journal.Stretch {
		p.Stood = true
		return journal.Stretch{Instance: "pay1", Generation: 1, Attempt: 1, Continued: true, Pruned: &p}
	}
	charged := journal.Stretch{Instance: "pay1", Generation: 1, Attempt: 1, Continued: true, Called: true, Records: []journal.Record{did("pay1", "charge", "done", 1)}}
	for name, c := range map[string]struct {
		one  journal.Stretch
		asks int // when pay failed
		done int // when it ended done
	}{
		"kept": {journal.Stretch{Instance: "pay1", Generation: 1, Attempt: 1, Continued: true, Called: true,
			Records: []journal.Record{did("pay1", "charge", "done", 1), giveBack("pay1", "charge", "?", 2)}}, 1, 1},
		"pruned":                                {line(journal.PrunedStretch{GaveBack: true, Doubt: true}), 1, 1},
		"pruned, by a line without a doubt":     {line(journal.PrunedStretch{GaveBack: true}), 1, 1},
		"kept, and nothing is in doubt":         {charged, 0, 0},
		"pruned, and its own refund was sure":   {line(journal.PrunedStretch{GaveBack: true, SureIfDone: true}), 0, 0},
		"pruned, and nothing was in doubt":      {line(journal.PrunedStretch{SureIfDone: true}), 0, 0},
		"pruned, by a line that leaves it open": {line(journal.PrunedStretch{}), 0, 1},
	} {
		for status, asks := range map[journal.RunStatus]int{journal.RunFailed: c.asks, journal.RunDone: c.done} {
			order, pay := ended("order"), ended("pay")
			pay.Status, pay.Past, pay.Generation = status, []journal.Stretch{c.one}, 2
			calls(&order, "pay", &pay, 1)
			order.Records = append(order.Records, giveBack("order", "pay", "done", 2))
			store := views{runs: map[journal.RunID]journal.View{"order": order, "pay": pay}}
			p, err := undo.Plan(context.Background(), store, "order", actions(t, act{name: "charge", keyed: true, book: &book{}}))
			if got := asksAbout(t, err); len(got) != asks || len(p.Effects) > 0 {
				t.Errorf("%s, pay %s: would undo %v and asks about %v, want nothing undone and %d questions", name, status, keysOf(p), got, asks)
			}
		}
	}
}

// One of two attempts started the child that gives back with the link to the charge, and the
// other forgot it, before or after. Both asked for the same, so what the child is stands, for
// undo of the order and for undo of the child alone. A call that asked the child for something
// else says nothing of what it does now, nor does one that was refused: the child gave nothing
// back for it.
func TestAChildLinkedAfterAResetIsACompensation(t *testing.T) {
	for name, c := range map[string]struct{ older, newer, asked, came string }{
		"the newer call has the link":                    {"", "charge#0", "order/back", "done"},
		"the older call has the link":                    {"charge#0", "", "order/back", "done"},
		"the older has it, and got no answer":            {"charge#0", "", "order/back", "?"},
		"the older has it, and was refused":              {"charge#0", "", "order/back", "no"},
		"the older has it, and asked for something else": {"charge#0", "", "order/back-other", "done"},
	} {
		t.Run(name, func(t *testing.T) {
			order, back := ended("order"), ended("back")
			refund := did("back", "refund", "done", 1)
			refund.Action = "refund"
			back.Records = append(back.Records, refund)
			calls(&order, "back", &back, 2)
			link := order.Children[0]
			older, newer, was := order.Records[0], order.Records[0], link
			older.Compensates, older.Started, older.Request, was.Identity = c.older, noon, c.asked, c.asked
			came := did("order", "back", c.came, 2)
			older.Status, older.Definite, older.Tries = came.Status, came.Definite, came.Tries
			newer.Attempt, newer.Seq, newer.Compensates, newer.Started = 2, 3, c.newer, noon
			order.Attempt = 2
			order.Past = []journal.Stretch{{Instance: "order", Generation: 1, Attempt: 1, Called: true, Records: []journal.Record{older}, Children: []journal.ChildLink{was}}}
			order.Records = []journal.Record{did("order", "charge", "done", 1), newer}
			store := views{runs: map[journal.RunID]journal.View{"order": order, "back": back}}
			does := actions(t, act{name: "charge", keyed: true, book: &book{}}, act{name: "refund", keyed: true, book: &book{}})
			same := c.asked == link.Identity && c.came != "no"
			p, err := undo.Plan(context.Background(), store, "order", does)
			listed := slices.ContainsFunc(append(asksAbout(t, err), keysOf(p)...), func(k string) bool { return strings.HasSuffix(k, "refund#0") })
			if listed == same {
				t.Errorf("would undo %v and asks about %v; the child is a refund: %v", keysOf(p), err, same)
			}
			if _, err := undo.Plan(context.Background(), store, "back", does); errors.Is(err, workflow.ErrMisuse) != same {
				t.Errorf("the child alone: %v; the child is a refund: %v", err, same)
			}
		})
	}
}

// The only history of a charge is the line of a pruned generation, and an undo gave it back while
// that was there. A person who is sent to the provider hears that first.
func TestTheRefusalOverAPrunedGenerationTellsOfAnUndo(t *testing.T) {
	const before = "an undo of this run began before"
	for name, c := range map[string]struct {
		undone int // the attempt that an undo touched, 0 for none
		says   bool
	}{"none": {0, false}, "in that attempt": {2, true}, "in one before it": {1, false}} {
		v := ended("order")
		v.Generation, v.Attempt = 2, 3
		v.Past = []journal.Stretch{{Instance: "order1", Generation: 1, Attempt: 2, Continued: true, Pruned: &journal.PrunedStretch{Stood: true}}}
		for n := 1; n < v.Attempt; n++ {
			end := journal.AttemptEnd{N: n}
			if n == c.undone {
				end.Undone = &journal.UndoMark{Whole: true}
			}
			v.Attempts = append(v.Attempts, end)
		}
		store := views{runs: map[journal.RunID]journal.View{"order": v}}
		_, err := undo.Plan(context.Background(), store, "order", actions(t, act{name: "charge", keyed: true, book: &book{}}))
		if err == nil || !strings.Contains(err.Error(), "was pruned") {
			t.Fatalf("setting: %s: %v", name, err)
		}
		if got := strings.Contains(err.Error(), before); got != c.says {
			t.Errorf("%s: %v, want it to tell of the undo: %v", name, err, c.says)
		}
	}
}
