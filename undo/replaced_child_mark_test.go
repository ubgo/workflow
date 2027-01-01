package undo_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// twicePaid is an order whose pay#0 was made by two children: NextKey put the second in the
// place of the first. The van has no driver, so the order failed after both.
type twicePaid struct {
	store       testStore
	pays        act
	first, next journal.RunID // the replaced child, and the one that the order built on
	down        bool
	sent        int
	order       workflow.Flow[string, string]
}

// run runs the order, or goes on with it.
func (o *twicePaid) run(more ...workflow.InlineOption) error {
	opts := append([]workflow.InlineOption{workflow.Store(o.store), workflow.RunIDOf("o")}, more...)
	_, err := workflow.RunInline(context.Background(), o.order, "10", opts...)
	return err
}

// newTwicePaid makes it.
func newTwicePaid(t *testing.T) *twicePaid {
	t.Helper()
	o := &twicePaid{store: newStore(), down: true}
	o.pays = act{name: "charge", keyed: true, book: &book{}}
	van := act{name: "van", keyed: true, fail: func(string) error {
		if o.down {
			return workflow.Permanent(errors.New("no driver"))
		}
		o.sent++
		return nil
	}}
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "card", sendsKey{o.pays}, in)
	})
	o.order = workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Call(ctx, "pay", pay, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "van", sendsKey{van}, in)
	})
	if err := o.run(); err == nil {
		t.Fatal("setting: the first attempt did not fail")
	}
	if err := o.run(workflow.ResetFrom("pay#0"), workflow.NextKey("pay#0")); err == nil {
		t.Fatal("setting: the van has no driver")
	}
	v, err := o.store.View(context.Background(), "o")
	if err != nil || v.Status != journal.RunFailed || v.Attempt != 2 || len(v.Children) != 1 || len(v.Past) != 1 || len(v.Past[0].Children) != 1 {
		t.Fatalf("setting: %s, attempt %d, children %v, past %v, %v", v.Status, v.Attempt, v.Children, v.Past, err)
	}
	was, is := v.Past[0].Children[0], v.Children[0]
	if was.Run == is.Run || was.Identity != is.Identity {
		t.Fatalf("setting: want two children under one identity: %+v, %+v", was, is)
	}
	o.first, o.next = was.Run, is.Run
	return o
}

// The second payment was given back by an undo of its child alone. Then a person starts the
// replaced child, which is done, once more: the same key goes out, and no money moves. That may
// not take the mark of the second one from the order, or the goods go out for nothing.
func TestAResetOfAReplacedChildKeepsTheMarkOfTheNewOne(t *testing.T) {
	o := newTwicePaid(t)
	if _, err := undo.Run(context.Background(), o.store, o.next, actions(t, o.pays)); err != nil || len(o.pays.book.list()) != 1 {
		t.Fatalf("setting: given back %v, %v", o.pays.book.list(), err)
	}
	o.down = false
	var no *journal.ForwardError
	if err := o.run(); !errors.As(err, &no) || o.sent != 0 {
		t.Fatalf("setting: the order is not held after the undo of its payment: %v, %d parcels", err, o.sent)
	}
	operatorReset(t, o.store, o.first, journal.ResetRequest{From: "card#0"})
	wantRefused(t, "a resume over the payment that was given back", o.run())
	if o.sent != 0 {
		t.Errorf("%d parcels went out, and the payment that the order built on was given back", o.sent)
	}
}

// Both charges were made. The one of the replaced child is given back, the other stands, and
// the order built on that one. It may go on, and nobody may say that its payment is back:
// who believes it pays a third time with NextKey.
func TestAnUndoOfAReplacedChildDoesNotHoldTheOrder(t *testing.T) {
	o := newTwicePaid(t)
	if _, err := undo.Run(context.Background(), o.store, o.first, actions(t, o.pays)); err != nil || len(o.pays.book.list()) != 1 {
		t.Fatalf("setting: given back %v, %v", o.pays.book.list(), err)
	}
	p, err := undo.Plan(context.Background(), o.store, o.next, actions(t, o.pays))
	if err != nil || len(p.Effects) != 1 || p.Effects[0].Undone {
		t.Fatalf("setting: the payment that the order built on does not stand: %+v, %v", p.Effects, err)
	}
	o.down = false
	v, err := o.store.View(context.Background(), "o")
	if err != nil {
		t.Fatal(err)
	}
	read := func(run journal.RunID) (journal.View, error) { return o.store.View(context.Background(), run) }
	_, err = journal.PlanReset(v, journal.ResetRequest{From: "van#0"}, read)
	var no *journal.ForwardError
	if errors.As(err, &no) {
		for _, w := range no.Ways {
			if w.Reset != nil && len(w.Reset.NextKey) > 0 {
				t.Errorf("who asks to go on from the van is offered a third payment: %+v", *w.Reset)
			}
		}
	}
	if err := o.run(); errors.As(err, &no) { // the van said no for good, so a resume only says that again
		t.Errorf("a resume is refused, though the payment of the order stands: %v", err)
	}
	if err := o.run(workflow.ResetFrom("van#0")); err != nil || o.sent != 1 {
		t.Errorf("the order is held, %d parcels, though its payment stands: %v", o.sent, err)
	}
}

// A charge was given back by undo. The reset that the library offers then pays anew, and the
// van refuses again. The new error lists what was not given back. The old charge is in it: it
// has to say there that an undo of it began, as the other lists do, or a person pays it back
// by hand once more.
func TestTheErrorAfterAnUndoSaysThatOneBegan(t *testing.T) {
	store := newStore()
	s := newShop(&book{})
	if err := s.run(store); err == nil || !strings.Contains(err.Error(), "not given back: card#0") {
		t.Fatalf("setting: %v", err)
	}
	if _, err := undo.Run(context.Background(), store, "o", actions(t, s.charge)); err != nil || len(s.charge.book.list()) != 1 {
		t.Fatalf("setting: given back %v, %v", s.charge.book.list(), err)
	}
	err := s.run(store, workflow.ResetFrom("card#0"), workflow.NextKey("card#0"))
	if err == nil || s.charges != 2 {
		t.Fatalf("setting: %d charges, %v", s.charges, err)
	}
	if _, left, found := strings.Cut(err.Error(), "not given back: "); !found || strings.Contains(left, "card#0 of attempt 1") && !strings.Contains(left, "undo") {
		t.Errorf("the charge of attempt 1 is back, and the error of attempt 2 says %v", err)
	}
}

// The same for a charge that sends no key, in the notes of a plan. Undo gave attempt 1's
// charge back, attempt 2 charged again. A plan of a third attempt may not say that the one of
// attempt 1 stands.
func TestThePlanAfterAnUndoSaysThatOneBegan(t *testing.T) {
	store, charges := newStore(), 0
	charge := act{name: "charge", book: &book{}, runs: &charges}
	van := act{name: "van", keyed: true, fail: func(string) error { return workflow.Permanent(errors.New("no driver")) }}
	order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "card", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "van", sendsKey{van}, in)
	})
	run := func(more ...workflow.InlineOption) error {
		_, err := workflow.RunInline(context.Background(), order, "10", append([]workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}, more...)...)
		return err
	}
	if err := run(); err == nil {
		t.Fatal("setting: the van has no driver")
	}
	if _, err := undo.Run(context.Background(), store, "o", actions(t, charge)); err != nil || len(charge.book.list()) != 1 {
		t.Fatalf("setting: given back %v, %v", charge.book.list(), err)
	}
	if err := run(workflow.ResetFrom("card#0"), workflow.NextKey("card#0")); err == nil || charges != 2 {
		t.Fatalf("setting: %d charges, %v", charges, err)
	}
	v, err := store.View(context.Background(), "o")
	if err != nil {
		t.Fatal(err)
	}
	read := func(run journal.RunID) (journal.View, error) { return store.View(context.Background(), run) }
	p, err := journal.PlanReset(v, journal.ResetRequest{From: "card#0"}, read)
	if err != nil {
		t.Fatalf("setting: %v", err)
	}
	found := false
	for _, n := range p.Notes {
		if !strings.Contains(n, "attempt 1") {
			continue
		}
		found = true
		if !strings.Contains(n, "undo") {
			t.Errorf("the charge of attempt 1 is back, and the plan says %q", n)
		}
	}
	if !found {
		t.Errorf("no note names attempt 1: %q", p.Notes)
	}
}

// A card was refused, and the flow paid with the second one. Undo gave that back. The reset
// that makes the second card anew says of it that it stands beside the first.
func TestThePlanSaysOfTheOtherCardThatAnUndoBegan(t *testing.T) {
	store, charges := newStore(), 0
	first := act{name: "first", keyed: true, fail: func(string) error { return workflow.Permanent(errors.New("refused")) }}
	second := act{name: "second", keyed: true, book: &book{}, runs: &charges}
	van := act{name: "van", keyed: true, fail: func(string) error { return workflow.Permanent(errors.New("no driver")) }}
	order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "card", sendsKey{first}, in); err != nil {
			if _, err := workflow.Do(ctx, "card2", sendsKey{second}, in); err != nil {
				return "", err
			}
		}
		return workflow.Do(ctx, "van", sendsKey{van}, in)
	})
	if _, err := workflow.RunInline(context.Background(), order, "10", workflow.Store(store), workflow.RunIDOf("o")); err == nil || charges != 1 {
		t.Fatalf("setting: %d charges, %v", charges, err)
	}
	if _, err := undo.Run(context.Background(), store, "o", actions(t, second)); err != nil || len(second.book.list()) != 1 {
		t.Fatalf("setting: given back %v, %v", second.book.list(), err)
	}
	v, err := store.View(context.Background(), "o")
	if err != nil {
		t.Fatal(err)
	}
	read := func(run journal.RunID) (journal.View, error) { return store.View(context.Background(), run) }
	p, err := journal.PlanReset(v, journal.ResetRequest{From: "card#0", NextKey: []string{"card2#0"}}, read)
	if err != nil {
		t.Fatalf("setting: %v", err)
	}
	for _, n := range p.Notes {
		if strings.Contains(n, "card2#0") && strings.Contains(n, "stands beside it") && !strings.Contains(n, "undo") {
			t.Errorf("card2 was given back, and the plan says %q", n)
		}
	}
}

// Two charges were made by one call, the second under a new key. Somebody keeps the second and
// has undo give back the first alone. A reset that keeps the second builds on nothing that is
// back. A resume is refused all the same, since the undo was asked for the whole order.
func TestAnUndoOfAnOlderTryAloneLeavesTheNewerOne(t *testing.T) {
	store := newStore()
	s := newShop(&book{})
	if err := s.run(store); err == nil {
		t.Fatal("setting: the order did not fail")
	}
	if err := s.run(store, workflow.ResetFrom("card#0"), workflow.NextKey("card#0")); err == nil || s.charges != 2 {
		t.Fatalf("setting: %d charges, %v", s.charges, err)
	}
	if res, err := undo.Run(context.Background(), store, "o", actions(t, s.charge), undo.Skip("card#0")); err != nil || len(res.Undone) != 1 {
		t.Fatalf("setting: %v, %v", res.Undone, err)
	}
	v, err := store.View(context.Background(), "o")
	if err != nil {
		t.Fatal(err)
	}
	if calls, holds := v.UndoHolds(); len(calls) != 0 || !holds {
		t.Errorf("the undo holds %v, %t: want no call, and the run", calls, holds)
	}
	read := func(run journal.RunID) (journal.View, error) { return store.View(context.Background(), run) }
	if _, err := journal.PlanReset(v, journal.ResetRequest{From: "parcel#0"}, read); err != nil {
		t.Errorf("a reset from the parcel, which keeps the newer charge: %v", err)
	}
	wantRefused(t, "a resume", s.run(store))
}

// An undo gave the first charge back. The second attempt charged anew, gave that back itself and
// failed, so it only goes forward. The way that is always there, a new run, comes with what to
// look at first: the charge that the undo may have left.
func TestTheAdviceForANewRunNamesWhatAnUndoTouched(t *testing.T) {
	store, refunds := newStore(), false
	charge := act{name: "charge", keyed: true, book: &book{}}
	refund := act{name: "refund", keyed: true}
	order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "card", sendsKey{charge}, in); err != nil {
			return "", err
		}
		card, _ := workflow.LastCall(ctx)
		if refunds {
			if _, err := workflow.Do(workflow.Compensating(ctx, card), "refund", sendsKey{refund}, in); err != nil {
				return "", err
			}
		}
		return "", workflow.Permanent(errors.New("no driver"))
	})
	run := func(more ...workflow.InlineOption) error {
		_, err := workflow.RunInline(context.Background(), order, "10", append([]workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}, more...)...)
		return err
	}
	if err := run(); err == nil {
		t.Fatal("setting: the order did not fail")
	}
	if _, err := undo.Run(context.Background(), store, "o", actions(t, charge)); err != nil {
		t.Fatal(err)
	}
	refunds = true
	if err := run(workflow.ResetFrom("card#0"), workflow.NextKey("card#0")); err == nil {
		t.Fatal("setting: the second attempt did not fail")
	}
	v, err := store.View(context.Background(), "o")
	if err != nil {
		t.Fatal(err)
	}
	_, err = journal.PlanReset(v, journal.ResetRequest{From: "card#0"}, func(run journal.RunID) (journal.View, error) { return store.View(context.Background(), run) })
	var no *journal.ForwardError
	if !errors.As(err, &no) || len(no.Ways) == 0 {
		t.Fatalf("setting: %v, want a refusal with its ways", err)
	}
	if text := no.Ways[len(no.Ways)-1].Text; !strings.Contains(text, "see with undo.Plan what an undo gave back of card#0") {
		t.Errorf("the way of a new run says nothing of the charge that the undo touched: %s", text)
	}
}
