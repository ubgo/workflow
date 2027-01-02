package undo_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// The first card is refused and the second pays. After a reset the order asks the second card
// alone, so one request stands at charge#1 in attempt 1 and at charge#0 in attempt 2. Once an
// undo gave it back, the refusal of a reset names that call, and the reset that is allowed. It
// has to say the same each time it is asked.
func TestTheWayAfterAnUndoIsTheSameEachTime(t *testing.T) {
	ctx, store, b := context.Background(), newStore(), &book{}
	paid := 0
	charge := act{name: "charge", keyed: true, book: b, fail: func(card string) error {
		if card == "first" {
			return workflow.Permanent(errors.New("declined"))
		}
		paid++
		return nil
	}}
	cards := []string{"first", "second"}
	fl := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
		for _, card := range cards {
			if _, err := workflow.Do(ctx, "charge", sendsKey{charge}, card); err == nil {
				break
			}
		}
		return workflow.Do(ctx, "ship", sendsKey{act{name: "ship", keyed: true, fail: func(string) error {
			return workflow.Permanent(errors.New("no driver"))
		}}}, "lamp")
	})
	run := func(more ...workflow.InlineOption) {
		t.Helper()
		opts := append([]workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}, more...)
		if _, err := workflow.RunInline(ctx, fl, "1", opts...); err == nil {
			t.Fatal("setting: the order has to fail at the parcel")
		}
	}
	run()
	cards = []string{"second"}
	run(workflow.ResetFrom("~start"))
	if _, err := undo.Run(ctx, store, "o", actions(t, charge)); err != nil {
		t.Fatal(err)
	}
	v, err := store.View(ctx, "o")
	if err != nil {
		t.Fatal(err)
	}
	request := func(rs []journal.Record, key string) string {
		i := slices.IndexFunc(rs, func(r journal.Record) bool { return r.Key == key })
		if i < 0 {
			return ""
		}
		return rs[i].Request
	}
	if len(v.Past) != 1 || request(v.Records, "charge#0") == "" || request(v.Records, "charge#1") != "" ||
		request(v.Records, "charge#0") != request(v.Past[0].Records, "charge#1") || paid != 2 || len(b.list()) != 1 {
		t.Fatalf("setting: the second card has to be charge#1 and then charge#0 under one request, and back once: %d, %v", paid, b.list())
	}

	texts, withReset := map[string]int{}, 0
	const times = 100
	for range times {
		_, err := journal.PlanReset(v, journal.ResetRequest{From: "ship#0"}, func(id journal.RunID) (journal.View, error) { return store.View(ctx, id) })
		var no *journal.ForwardError
		if !errors.As(err, &no) {
			t.Fatalf("setting: %v, want a refusal because of the undo", err)
		}
		texts[err.Error()]++
		if slices.ContainsFunc(no.Ways, func(w journal.Way) bool { return w.Reset != nil }) {
			withReset++
		}
	}
	if withReset != times {
		t.Errorf("%d of %d refusals name the reset that is allowed", withReset, times)
	}
	if len(texts) != 1 {
		t.Errorf("one question has %d answers:", len(texts))
		for text, n := range texts {
			t.Errorf("%d times: %s", n, text)
		}
	}
}
