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

// Each refusal says what to do about it. A call that nobody knows the end of is not told
// to get an undo action, which it may have, and one without a key is not told to ask again.
func TestARefusalSaysTheWayOut(t *testing.T) {
	ctx := context.Background()
	noReply := func(string) error { return errors.New("no reply") }
	const reset, hand, pass = "reset the run from there", "look at the provider", "pass its undo action"
	for name, c := range map[string]struct {
		does   act
		inBody bool // the flow does it itself, outside any saved call
		undos  bool // its undo action is passed
		says   []string
	}{
		"no reply, with a key":      {does: act{name: "print", keyed: true, fail: noReply}, undos: true, says: []string{reset, hand}},
		"no reply, without a key":   {does: act{name: "print", fail: noReply}, undos: true, says: []string{hand}},
		"finished, and no undo":     {does: act{name: "print", keyed: true}, says: []string{pass}},
		"no reply, in the body":     {does: act{name: "print", fail: noReply}, inBody: true, undos: true, says: []string{hand}},
		"no reply, and no undo too": {does: act{name: "print", keyed: true, fail: noReply}, says: []string{reset, hand}},
	} {
		t.Run(name, func(t *testing.T) {
			b := &book{}
			c.does.book = b
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				if c.inBody {
					return c.does.Run(ctx, in)
				}
				return workflow.Do(ctx, "print", c.does, in)
			})
			store := newStore()
			if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o")); (err != nil) != (c.does.fail != nil) {
				t.Fatalf("setting: %v", err)
			}
			var undos []undo.Action
			if c.undos {
				undos = actions(t, c.does)
			}
			_, err := undo.Plan(ctx, store, "o", undos)
			var not *undo.NotCoveredError
			if !errors.As(err, &not) || len(not.Keys) != 1 {
				t.Fatalf("undo.Plan: %v, want one call not covered", err)
			}
			for _, words := range []string{reset, hand, pass} {
				want := false
				for _, s := range c.says {
					want = want || s == words
				}
				if strings.Contains(err.Error(), words) != want {
					t.Errorf("%q in the refusal: want %v\n%v", words, want, err)
				}
			}
			if !strings.Contains(err.Error(), "undo.Skip") {
				t.Errorf("the refusal does not say that Skip passes over it: %v", err)
			}
			if !strings.Contains(err.Error(), "do not resume this run") {
				t.Errorf("the refusal does not say that nothing holds the run after a refund by hand: %v", err)
			}
		})
	}
}

// drawing leaves nothing behind, and its end is as the test says.
type drawing struct {
	noEffect
	keyed bool
	run   func() error
}

func (d drawing) Keyed() bool { return d.keyed }
func (d drawing) Run(ctx context.Context, in string) (string, error) {
	if d.keyed {
		workflow.CallKey(ctx)
	}
	return in, d.run()
}

// cancelled is a store that shows a run that could go on as cancelled.
type cancelled struct{ journal.InlineStore }

func (e cancelled) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	v, err := e.InlineStore.View(ctx, run)
	if !v.Status.Stopped() {
		v.Status = journal.RunCancelled
	}
	return v, err
}

// Undo passes over a call without an effect also when nobody knows how it ended.
func TestUndoPassesOverANoEffectCallThatNobodyKnowsTheEndOf(t *testing.T) {
	for name, keyed := range map[string]bool{"with a key": true, "without a key": false} {
		for how, cut := range map[string]bool{"no reply": false, "cut off in the middle": true} {
			t.Run(name+", "+how, func(t *testing.T) {
				b := &book{}
				charge := act{name: "charge", keyed: true, book: b}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				page := drawing{keyed: keyed, run: func() error {
					if cut {
						cancel()
					}
					return errors.New("no reply")
				}}
				fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
					if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
						return "", err
					}
					return workflow.Do(ctx, "page", page, in)
				})
				store := newStore()
				if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o")); err == nil {
					t.Fatal("setting: the page did not fail")
				}
				bg := context.Background()
				v, err := store.View(bg, "o")
				if i := len(v.Records) - 1; err != nil || i < 0 || v.Records[i].Key != "page#0" || !v.Records[i].Unknown() || v.Status.Stopped() == cut {
					t.Fatalf("setting: the run is %s with %+v, %v", v.Status, v.Records, err)
				}
				res, err := undo.Run(bg, cancelled{noMark{store}}, "o", actions(t, charge))
				if err != nil || len(res.Undone) != 1 || len(b.list()) != 1 {
					t.Errorf("undone %v, %v, book %v; want the charge alone", res.Undone, err, b.list())
				}
			})
		}
	}
}

// A ref by flow and key has no id. Whoever passes that empty id on hears it, and is not told
// that the run is gone.
func TestAnEmptyRunIDIsRefused(t *testing.T) {
	ctx, store := context.Background(), newStore()
	read := func(id journal.RunID) (journal.View, error) { return store.View(ctx, id) }
	_, planned := undo.Plan(ctx, store, "", nil)
	_, ran := undo.Run(ctx, store, "", nil)
	stands := journal.Standings(read, "", func(journal.Standing) error { return nil })
	for who, err := range map[string]error{"undo.Plan": planned, "undo.Run": ran, "journal.Standings": stands} {
		if !errors.Is(err, workflow.ErrMisuse) || errors.Is(err, journal.ErrNotFound) || !strings.Contains(err.Error(), "empty id") {
			t.Errorf("%s: %v; want a refusal that names the empty id", who, err)
		}
	}
}
