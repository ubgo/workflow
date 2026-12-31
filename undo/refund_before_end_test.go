package undo_test

import (
	"context"
	"errors"
	"slices"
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

// Attempt 1 started the child that gives back without the link to the charge. The code was
// mended, and attempt 2 started the same child with the link: the newest call says what the
// child is, for undo of the order and for undo of the child alone.
func TestAChildLinkedAfterAResetIsACompensation(t *testing.T) {
	order, back := ended("order"), ended("back")
	refund := did("back", "refund", "done", 1)
	refund.Action = "refund"
	back.Records = append(back.Records, refund)
	calls(&order, "back", &back, 2)
	old, link := order.Records[0], order.Children
	linked := old
	linked.Attempt, linked.Seq, linked.Compensates, linked.Started = 2, 3, "charge#0", noon
	order.Attempt = 2
	order.Past = []journal.Stretch{{Instance: "order", Generation: 1, Attempt: 1, Called: true, Records: []journal.Record{old}, Children: link}}
	order.Records = []journal.Record{did("order", "charge", "done", 1), linked}
	store := views{runs: map[journal.RunID]journal.View{"order": order, "back": back}}
	does := actions(t, act{name: "charge", keyed: true, book: &book{}}, act{name: "refund", keyed: true, book: &book{}})
	p, err := undo.Plan(context.Background(), store, "order", does)
	if got := asksAbout(t, err); len(got) > 0 || len(p.Effects) > 0 {
		t.Errorf("would undo %v and asks about %v; want neither: the charge was given back", keysOf(p), got)
	}
	if p, err := undo.Plan(context.Background(), store, "back", does); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("the child alone: would undo %v (%v), want a refusal: it is a refund", keysOf(p), err)
	}
}
