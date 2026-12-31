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

// noEnd is a codec that refuses for good to seal the result of an undo run itself. That of
// its call it seals.
type noEnd struct{ sealed }

func (c noEnd) Marshal(ctx context.Context, info journal.CodecInfo, v any) ([]byte, error) {
	if info.Flow == undo.FlowName && info.Payload == journal.PayloadOutput && info.Key == "" {
		return nil, workflow.Permanent(errors.New("this result cannot be sealed"))
	}
	return c.sealed.Marshal(ctx, info, v)
}

// The money is back, and then the undo run fails, since its own result cannot be saved. The
// call of the undo run says that it did its work. So Run tells it as undone, then and later,
// and Plan does too: somebody who hears that it failed pays back by hand, a second time.
func TestAnUndoWhoseRunFailedAfterItIsDone(t *testing.T) {
	ctx, b := context.Background(), &book{}
	charge := act{name: "charge", keyed: true, book: b}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "charge", charge, in) })
	store := journal.WithCodec(newStore(), noEnd{})
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	for _, when := range []string{"at first", "again"} {
		res, err := undo.Run(ctx, store, "o", actions(t, charge))
		if err != nil || !slices.Equal(res.Undone, []string{"charge#0"}) {
			t.Fatalf("%s: undone %v (%v), want charge#0", when, res.Undone, err)
		}
		if v, err := store.View(ctx, res.Runs[0].ID); err != nil || v.Status != journal.RunFailed {
			t.Fatalf("setting, %s: the undo run is %s (%v), want one that failed", when, v.Status, err)
		}
	}
	if got := b.list(); len(got) != 1 {
		t.Errorf("gave back %q, want it once", got)
	}
	plan, err := undo.Plan(ctx, store, "o", actions(t, charge))
	if err != nil || len(plan.Effects) != 1 || !plan.Effects[0].Undone {
		t.Errorf("the plan has %+v (%v), want one effect that is undone", plan.Effects, err)
	}
}

// The money is back, the undo run failed after that, and somebody cancelled it to clean up.
// Run says that the charge is undone, as Plan does: who reads that a cancelled undo has to be
// made good by hand would pay it back a second time.
func TestAnUndoRunCancelledAfterItsWorkIsDone(t *testing.T) {
	ctx, b := context.Background(), &book{}
	charge := act{name: "charge", keyed: true, book: b}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "charge", charge, in) })
	plain := newStore()
	store := journal.WithCodec(plain, noEnd{})
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	res, err := undo.Run(ctx, store, "o", actions(t, charge))
	if err != nil || len(res.Runs) != 1 {
		t.Fatalf("setting: %+v, %v", res, err)
	}
	id := res.Runs[0].ID
	if _, err := plain.Cancel(ctx, id, time.Now(), false); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if v, err := store.View(ctx, id); err != nil || v.Status != journal.RunCancelled || len(b.list()) != 1 {
		t.Fatalf("setting: the undo run is %s (%v), given back %q", v.Status, err, b.list())
	}
	plan, err := undo.Plan(ctx, store, "o", actions(t, charge))
	if err != nil || len(plan.Effects) != 1 || !plan.Effects[0].Undone {
		t.Errorf("the plan has %+v (%v), want one effect that is undone", plan.Effects, err)
	}
	res, err = undo.Run(ctx, store, "o", actions(t, charge))
	if err != nil || !slices.Equal(res.Undone, []string{"charge#0"}) {
		t.Errorf("Run says undone %v and %v; want charge#0, as Plan says", res.Undone, err)
	}
	if got := b.list(); len(got) != 1 {
		t.Errorf("gave back %q, want it once", got)
	}
}

// Undo gave back what the first release charged. Then the run is reset, by a release in
// which the action is keyed otherwise, and charges again: undo cannot count the two and asks
// a person. It says of the first one that it is back already. Who read only "give back by
// hand" for both names would pay one back twice.
func TestARefusalNamesWhatUndoGaveBackAlready(t *testing.T) {
	const back, hand = "undo gave this one back already", "give back by hand"
	for name, keyedFirst := range map[string]bool{"the key was dropped": true, "the key is new": false} {
		for _, undoneBefore := range []bool{true, false} {
			ctx, b, keyed := context.Background(), &book{}, keyedFirst
			charge := act{name: "charge", keyedBy: &keyed, book: b}
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "charge", charge, in) })
			store := newStore()
			run := func() {
				t.Helper()
				if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o")); err != nil {
					t.Fatalf("setting: %v", err)
				}
			}
			run()
			if undoneBefore {
				if _, err := undo.Run(ctx, store, "o", actions(t, charge)); err != nil {
					t.Fatalf("setting: %v", err)
				}
			}
			operatorReset(t, store, "o", journal.ResetRequest{From: "charge#0"})
			keyed = !keyed
			run()

			_, err := undo.Plan(ctx, store, "o", actions(t, charge))
			if got := asksAbout(t, err); len(got) != 2 {
				t.Fatalf("%s: asks about %v, want both charges", name, got)
			}
			if got := strings.Count(err.Error(), back); got != map[bool]int{true: 1, false: 0}[undoneBefore] {
				t.Errorf("%s, undone before %v: %d charges are told as given back already: %v", name, undoneBefore, got, err)
			}
			if got := strings.Count(err.Error(), hand); got != map[bool]int{true: 1, false: 2}[undoneBefore] {
				t.Errorf("%s, undone before %v: %d charges are to give back by hand: %v", name, undoneBefore, got, err)
			}
			if undoneBefore {
				if first, _, ok := strings.Cut(err.Error(), "; charge#0 ("); !ok || !strings.Contains(first, "a1/charge#0 (") || !strings.Contains(first, back) {
					t.Errorf("%s: the older charge is not told as given back: %v", name, err)
				}
			}
		}
	}
}
