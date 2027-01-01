package undo_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// shop is an order that charges and then sends a parcel, which has no driver at first.
type shop struct {
	charge, van act
	charges     int
	sent        int
	down        bool
	parcel      workflow.Flow[string, string]
	order       workflow.Flow[string, string]
}

func newShop(b *book) *shop {
	s := &shop{down: true}
	s.charge = act{name: "charge", keyed: true, book: b, runs: &s.charges}
	s.van = act{name: "van", keyed: true, fail: func(string) error {
		if s.down {
			return workflow.Permanent(errors.New("no driver"))
		}
		s.sent++
		return nil
	}}
	s.parcel = workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "van", sendsKey{s.van}, in)
	})
	s.order = workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "card", sendsKey{s.charge}, in); err != nil {
			return "", err
		}
		return workflow.Call(ctx, "parcel", s.parcel, in)
	})
	return s
}

// run runs the order, or goes on with it.
func (s *shop) run(store journal.InlineStore, more ...workflow.InlineOption) error {
	opts := append([]workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}, more...)
	_, err := workflow.RunInline(context.Background(), s.order, "10", opts...)
	return err
}

// failed runs the order until it failed, with a driver from then on.
func (s *shop) failed(t *testing.T, store journal.InlineStore) {
	t.Helper()
	if err := s.run(store); err == nil {
		t.Fatal("setting: the van has no driver")
	}
	s.down = false
}

// wantRefused checks that err refuses to build on what an undo gave back.
func wantRefused(t *testing.T, what string, err error) {
	t.Helper()
	var no *journal.ForwardError
	if !errors.As(err, &no) {
		t.Errorf("%s: %v, want it refused", what, err)
	}
}

// While undo gives the charge back, a colleague starts the order again, in each way there
// is. Each is refused, so the order does not go out for a charge that was refunded.
func TestNobodyStartsARunAgainBehindAnUndo(t *testing.T) {
	store, b := newStore(), &book{}
	s := newShop(b)
	s.failed(t, store)
	asked := 0
	startAgain := func() error {
		asked++
		wantRefused(t, "the same call again", s.run(store))
		wantRefused(t, "a reset from the parcel", s.run(store, workflow.ResetFrom("parcel#0")))
		wantRefused(t, "a reset from the charge", s.run(store, workflow.ResetFrom("card#0")))
		return nil
	}
	s.charge.undoFail = startAgain
	if _, err := undo.Run(context.Background(), store, "o", actions(t, s.charge)); err != nil {
		t.Fatal(err)
	}
	if err := startAgain(); err != nil || asked != 2 { // and when the undo is done
		t.Fatalf("asked %d times, %v", asked, err)
	}
	if s.sent != 0 || s.charges != 1 || len(b.list()) != 1 {
		t.Errorf("%d parcels sent, %d charges, given back %v", s.sent, s.charges, b.list())
	}
}

// The parcel did nothing that undo could give back. Started again alone it would still
// send an order whose charge was refunded.
func TestAChildOfAnUndoneRunDoesNotGoOnAlone(t *testing.T) {
	ctx, store, b := context.Background(), newStore(), &book{}
	s := newShop(b)
	s.failed(t, store)
	v, err := store.View(ctx, "o")
	if err != nil || len(v.Children) != 1 {
		t.Fatalf("setting: %v, %v", v.Children, err)
	}
	parcel := v.Children[0].Run
	if _, err := undo.Run(ctx, store, "o", actions(t, s.charge)); err != nil {
		t.Fatal(err)
	}
	p, err := store.View(ctx, parcel)
	if err != nil {
		t.Fatal(err)
	}
	read := func(run journal.RunID) (journal.View, error) { return store.View(ctx, run) }
	_, err = journal.PlanReset(p, journal.ResetRequest{From: "van#0"}, read)
	wantRefused(t, "a reset of the parcel alone", err)
}

// With NextKey for the charge the order starts again and pays anew. An undo of it then
// gives back the new charge, and not the old one twice.
func TestANewChargeAfterAnUndo(t *testing.T) {
	ctx, store, b := context.Background(), newStore(), &book{}
	s := newShop(b)
	s.failed(t, store)
	if _, err := undo.Run(ctx, store, "o", actions(t, s.charge)); err != nil {
		t.Fatal(err)
	}
	if err := s.run(store, workflow.ResetFrom("card#0"), workflow.NextKey("card#0")); err != nil {
		t.Fatal(err)
	}
	if s.charges != 2 || s.sent != 1 {
		t.Fatalf("%d charges and %d parcels, want a second charge and one parcel", s.charges, s.sent)
	}
	if _, err := undo.Run(ctx, store, "o", actions(t, s.charge), undo.Skip("parcel#0/van#0")); err != nil {
		t.Fatal(err)
	}
	if got := b.list(); len(got) != 2 {
		t.Errorf("given back %v, want each of the two charges once", got)
	}
}

// oldStore does not know the mark, as one that was written before it.
type oldStore struct{ journal.InlineStore }

func (s oldStore) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	req.Undone = nil
	return s.InlineStore.Begin(ctx, req)
}

func TestAStoreThatCannotMarkUndoesNothing(t *testing.T) {
	store, b := newStore(), &book{}
	s := newShop(b)
	s.failed(t, store)
	_, err := undo.Run(context.Background(), oldStore{store}, "o", actions(t, s.charge))
	if !errors.Is(err, workflow.ErrMisuse) || len(b.list()) != 0 {
		t.Errorf("given back %v: %v", b.list(), err)
	}
	if err := s.run(store); errors.Is(err, journal.ErrLeaseLost) {
		t.Errorf("the run is still held: %v", err)
	}
}

// dying fails the first Begin of an undo run, as a program does that ends there.
type dying struct {
	journal.InlineStore
	dead *bool
}

func (s dying) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	if req.UndoOf != "" && !*s.dead {
		*s.dead = true
		return journal.Begun{}, errors.New("killed")
	}
	return s.InlineStore.Begin(ctx, req)
}

// A program ends right after the marks. Nothing was given back yet, and the next Run does it.
func TestAnUndoThatEndsAfterItsMarks(t *testing.T) {
	ctx, store, b, dead := context.Background(), newStore(), &book{}, false
	s := newShop(b)
	s.failed(t, store)
	if _, err := undo.Run(ctx, dying{store, &dead}, "o", actions(t, s.charge)); err == nil || len(b.list()) != 0 {
		t.Fatalf("setting: given back %v: %v", b.list(), err)
	}
	wantRefused(t, "the order, half undone", s.run(store))
	for range 2 {
		if _, err := undo.Run(ctx, store, "o", actions(t, s.charge)); err != nil || len(b.list()) != 1 {
			t.Fatalf("given back %v: %v", b.list(), err)
		}
	}
}

// A plan only looks, and an undo that has nothing to give back did nothing to the run.
func TestOnlyAnUndoThatGivesBackMarks(t *testing.T) {
	ctx, store, b := context.Background(), newStore(), &book{}
	s := newShop(b)
	s.failed(t, store)
	if _, err := undo.Plan(ctx, store, "o", actions(t, s.charge)); err != nil {
		t.Fatal(err)
	}
	if _, err := undo.Run(ctx, store, "o", nil, undo.Skip("card#0")); err != nil {
		t.Fatal(err)
	}
	if v, err := store.View(ctx, "o"); err != nil || v.Undone != nil {
		t.Errorf("the mark is %+v, %v", v.Undone, err)
	}
}

// While an order is undone, somebody undoes its child alone. Both end, and nothing is
// given back twice: a mark is no change of a run.
func TestTwoUndosOfOneFamilyAtOnce(t *testing.T) {
	ctx, store, b := context.Background(), newStore(), &book{}
	charge, fee := act{name: "charge", keyed: true, book: b}, act{name: "fee", keyed: true, book: b}
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "card", sendsKey{charge}, in)
	})
	order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Call(ctx, "pay", pay, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "fee", sendsKey{fee}, in)
	})
	if _, err := workflow.RunInline(ctx, order, "10", workflow.Store(store), workflow.RunIDOf("o")); err != nil {
		t.Fatal(err)
	}
	v, err := store.View(ctx, "o")
	if err != nil || len(v.Children) != 1 {
		t.Fatalf("setting: %v, %v", v.Children, err)
	}
	fee.undoFail = func() error { // the fee was made last, so it goes back first
		_, err := undo.Run(ctx, store, v.Children[0].Run, actions(t, charge))
		return err
	}
	if _, err := undo.Run(ctx, store, "o", actions(t, charge, fee)); err != nil {
		t.Fatal(err)
	}
	got := b.list()
	slices.Sort(got)
	if len(got) != 2 || got[0] == got[1] {
		t.Errorf("given back %v, want the charge and the fee once", got)
	}
}

// goesOn has the order go on, as a resume does, when the undo comes to mark its first run.
type goesOn struct {
	journal.InlineStore
	before func()
	marked *[]journal.RunID
}

func (s goesOn) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	if req.Undone != nil && len(*s.marked) == 0 {
		s.before()
	}
	b, err := s.InlineStore.Begin(ctx, req)
	if req.Undone != nil {
		*s.marked = append(*s.marked, req.Run)
	}
	return b, err
}

// An undo of the child alone comes too late: the order above it was started again just
// before. No run keeps a mark, since nothing was given back.
func TestAnUndoThatComesTooLateLeavesNoMark(t *testing.T) {
	ctx, store, b := context.Background(), newStore(), &book{}
	charge := act{name: "charge", keyed: true, book: b}
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "card", sendsKey{charge}, in)
	})
	order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Call(ctx, "pay", pay, in); err != nil {
			return "", err
		}
		return "", errors.New("no stock")
	})
	const top = "z-order" // its id comes after that of its child
	if _, err := workflow.RunInline(ctx, order, "10", workflow.Store(store), workflow.RunIDOf(top)); err == nil {
		t.Fatal("setting: the order failed")
	}
	v, err := store.View(ctx, top)
	if err != nil || len(v.Children) != 1 {
		t.Fatalf("setting: %v, %v", v.Children, err)
	}
	child, marked := v.Children[0].Run, []journal.RunID{}
	late := goesOn{store, func() { operatorReset(t, store, top, journal.ResetRequest{From: journal.FromStart, KeepDone: true}) }, &marked}
	if _, err := undo.Run(ctx, late, child, actions(t, charge)); !errors.Is(err, undo.ErrNotStopped) || len(b.list()) != 0 {
		t.Fatalf("given back %v: %v", b.list(), err)
	}
	if !slices.Equal(marked, []journal.RunID{top}) {
		t.Errorf("asked to mark %v, want the order first and then nobody", marked)
	}
	for _, run := range []journal.RunID{top, child} {
		if v, err := store.View(ctx, run); err != nil || v.Undone != nil {
			t.Errorf("run %s has the mark %+v, %v", run, v.Undone, err)
		}
	}
}

// A charge without a key was given back, and a person makes it anew. The bank refuses the new
// one. The flow hears of the old charge, as nobody here knows whether its undo ended well, and
// hears too that an undo of it began.
func TestARefusalAfterAnUndoTellsOfTheUndo(t *testing.T) {
	ctx, store := context.Background(), newStore()
	isRefused := false
	charge := act{name: "charge", book: &book{}, fail: func(string) error {
		if isRefused {
			return workflow.Permanent(errors.New("no money"))
		}
		return nil
	}}
	var heard error
	order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, heard = workflow.Do(ctx, "card", charge, in); heard != nil {
			return "", heard
		}
		return "", errors.New("no courier")
	})
	run := func(more ...workflow.InlineOption) {
		_, _ = workflow.RunInline(ctx, order, "10", append(more, workflow.Store(store), workflow.RunIDOf("o"))...)
	}
	run()
	if _, err := undo.Run(ctx, store, "o", actions(t, charge)); err != nil {
		t.Fatal(err)
	}
	isRefused = true
	run(workflow.ResetFrom("card#0"), workflow.NextKey("card#0"))
	if heard == nil || workflow.IsPermanent(heard) || !strings.Contains(heard.Error(), "an undo of that began since") {
		t.Errorf("the flow hears %v, permanent %v; want the old charge, and its undo", heard, workflow.IsPermanent(heard))
	}
}
