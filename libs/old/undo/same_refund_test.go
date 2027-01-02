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

// TestARefundWithoutAnswerIsSentAgainAsItWas: the bank was asked for a refund and its reply
// was lost. After a reset from the refund the new code makes the same request, in one row as
// it was, in the others with another action or without its key. The other bank never saw
// the key, so it would pay too: the run stops as changed before anything is sent, and undo
// still asks a person. The same holds for a refund that a child makes.
func TestARefundWithoutAnswerIsSentAgainAsItWas(t *testing.T) {
	for name, c := range map[string]struct {
		action string
		keyed  bool
		same   bool
		says   string
	}{
		"the same action":         {action: "refund", keyed: true, same: true},
		"another action":          {action: "refund-two", keyed: true, says: "with action refund-two, where it was refund"},
		"the same without a key":  {action: "refund", says: "without its key"},
		"another without its key": {action: "refund-two", says: "with action refund-two, where it was refund"},
	} {
		for _, below := range []bool{false, true} {
			t.Run(name+map[bool]string{true: ", in a child"}[below], func(t *testing.T) {
				ctx, store, first, second := context.Background(), newStore(), 0, 0
				charge := act{name: "charge", keyed: true, book: &book{}}
				var refund workflow.Action[string, string] = sendsKey{act{name: "refund", keyed: true, runs: &first, fail: func(string) error { return errors.New("no answer") }}}
				back := workflow.Define("back", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "refund", refund, in) })
				fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
					out, err := workflow.Do(ctx, "charge", charge, in)
					if err != nil {
						return "", err
					}
					paid, _ := workflow.LastCall(ctx)
					if below {
						return workflow.Call(workflow.Compensating(ctx, paid), "refund", back, out)
					}
					return workflow.Do(workflow.Compensating(ctx, paid), "refund", refund, out)
				})
				run := func(more ...workflow.InlineOption) error {
					_, err := workflow.RunInline(ctx, fl, "o1", append(more, workflow.Store(store), workflow.RunIDOf("o"))...)
					return err
				}
				if err := run(); err == nil || first != 1 {
					t.Fatalf("setting: %v after %d refunds", err, first)
				}
				asks := func(when string) {
					t.Helper()
					var nc *undo.NotCoveredError
					if p, err := undo.Plan(ctx, store, "o", actions(t, charge)); !errors.As(err, &nc) || !slices.Equal(nc.Keys, []string{"charge#0"}) {
						t.Errorf("%s undo says %+v, %v; want it to ask about charge#0", when, p, err)
					}
				}
				asks("before the reset")

				again := act{name: c.action, keyed: c.keyed, runs: &second}
				if refund = again; c.keyed {
					refund = sendsKey{again}
				}
				err := run(workflow.ResetFrom("refund#0"))
				if c.same {
					if p, perr := undo.Plan(ctx, store, "o", actions(t, charge)); err != nil || second != 1 || perr != nil || len(p.Effects) != 0 || len(p.GivenBack) != 1 {
						t.Errorf("sent again %d times (%v), and undo says %+v, %v", second, err, p, perr)
					}
					return
				}
				if second != 0 {
					t.Errorf("a second refund went out by %s", c.action)
				}
				if err == nil || !below && (!errors.Is(err, workflow.ErrChanged) || !strings.Contains(err.Error(), c.says)) { // the page of the child says why it stopped
					t.Errorf("the run ended with %v, want ErrChanged that says %q", err, c.says)
				}
				asks("after the reset")
			})
		}
	}
}

// TestARefundRefusedInTheFirstAttempt: a child charges, and its bank refuses to give the
// money back. The next attempt asks for the charge under the same key and gets no answer.
// Then the order gives back the Call. It is one charge, and nobody knows whether the order
// was told of it: undo asks, and the error of the order says that something may be left.
func TestARefundRefusedInTheFirstAttempt(t *testing.T) {
	ctx, store, attempt := context.Background(), newStore(), 1
	charge := sendsKey{act{name: "charge", keyed: true, book: &book{}, fail: func(string) error {
		if attempt == 2 {
			return errors.New("no answer")
		}
		return nil
	}}}
	no := act{name: "own-refund", keyed: true, fail: func(string) error { return workflow.Permanent(errors.New("too late")) }}
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		out, err := workflow.Do(ctx, "charge", charge, in)
		if err != nil {
			return "", err
		}
		paid, _ := workflow.LastCall(ctx)
		_, err = workflow.Do(workflow.Compensating(ctx, paid), "own-refund", sendsKey{no}, out)
		return "", err
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := workflow.Call(ctx, "pay", pay, in)
		if err == nil || attempt == 1 {
			return "", err
		}
		paid, _ := workflow.LastCall(ctx)
		if _, err := workflow.Do(workflow.Compensating(ctx, paid), "refund", act{name: "refund", keyed: true}, in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no card"))
	})
	run := func(more ...workflow.InlineOption) error {
		_, err := workflow.RunInline(ctx, fl, "o1", append(more, workflow.Store(store), workflow.RunIDOf("o"))...)
		return err
	}
	if err := run(); err == nil {
		t.Fatal("setting: the first attempt did not fail")
	}
	attempt = 2
	err := run(workflow.ResetFrom("pay#0"))
	v, verr := store.View(ctx, "o")
	if err == nil || verr != nil || len(v.Children) != 1 {
		t.Fatalf("setting: %v, %v", err, verr)
	}
	if kid, err := store.View(ctx, v.Children[0].Run); err != nil || len(kid.Past) != 1 || len(kid.Records) != 1 || !kid.Records[0].Unknown() {
		t.Fatalf("setting: %+v, %v", kid, err)
	}
	if workflow.IsPermanent(err) {
		t.Errorf("the order says for sure that nothing is left: %v", err)
	}
	var nc *undo.NotCoveredError
	if p, err := undo.Plan(ctx, store, "o", actions(t, charge.act)); !errors.As(err, &nc) {
		t.Errorf("undo asks nobody: %+v, %v", p, err)
	}
}

// looking is a call that changes nothing.
type looking struct{ act }

func (looking) ReadOnly() bool { return true }

// TestALookIsNoTryToUndo: a child looks up its charge on the ctx of Compensating and gives
// nothing back. Then the order gives back the child's Call. That is as clear as without
// the look.
func TestALookIsNoTryToUndo(t *testing.T) {
	for name, looks := range map[string]bool{"without the look": false, "with the look": true} {
		t.Run(name, func(t *testing.T) {
			ctx, store := context.Background(), newStore()
			charge := act{name: "charge", keyed: true, book: &book{}}
			pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
					return "", err
				}
				if paid, _ := workflow.LastCall(ctx); looks {
					if _, err := workflow.Do(workflow.Compensating(ctx, paid), "look", looking{act{name: "look"}}, in); err != nil {
						return "", err
					}
				}
				return in, nil
			})
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				out, err := workflow.Call(ctx, "pay", pay, in)
				if err != nil {
					return "", err
				}
				paid, _ := workflow.LastCall(ctx)
				if _, err := workflow.Do(workflow.Compensating(ctx, paid), "refund", act{name: "refund", keyed: true}, out); err != nil {
					return "", err
				}
				return "", workflow.Permanent(errors.New("no courier"))
			})
			_, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o"))
			if err == nil {
				t.Fatal("setting: the order did not fail")
			}
			if !workflow.IsPermanent(err) {
				t.Errorf("all was given back, and the error of the order is %q, not permanent", err)
			}
			if p, err := undo.Plan(ctx, store, "o", actions(t, charge)); err != nil || len(p.GivenBack) != 1 {
				t.Errorf("all was given back, and undo says %+v, %v", p.GivenBack, err)
			}
		})
	}
}

// meanwhile is a store on which another Run of the same undo is made right after the first
// read of a failed undo run.
type meanwhile struct {
	journal.InlineStore
	id    journal.RunID
	other func()
}

func (m *meanwhile) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	v, err := m.InlineStore.View(ctx, run)
	if other := m.other; run == m.id && err == nil && v.Status == journal.RunFailed && other != nil {
		m.other = nil
		other()
	}
	return v, err
}

// TestTwoRunsTakeUpOneFailedUndo: an undo failed, and two Runs take it up at once. One reads
// that it failed, the other gives the charge back. The first must not begin the undo again:
// the bank would answer that it was given back already, and the undo would end as failed.
func TestTwoRunsTakeUpOneFailedUndo(t *testing.T) {
	ctx, store, b, calls := context.Background(), newStore(), &book{}, 0
	charge := act{name: "charge", keyed: true, book: b, undoFail: func() error {
		switch calls++; calls {
		case 1:
			return errors.New("the bank is down")
		case 2:
			return nil
		}
		return workflow.Permanent(errors.New("given back already"))
	}}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "charge", charge, in) })
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o")); err != nil {
		t.Fatal(err)
	}
	if _, err := undo.Run(ctx, store, "o", actions(t, charge)); err == nil || calls != 1 {
		t.Fatalf("setting: the undo did not fail: %v after %d calls", err, calls)
	}
	p, err := undo.Plan(ctx, store, "o", actions(t, charge))
	if err != nil || len(p.Effects) != 1 || p.Effects[0].Undone {
		t.Fatalf("setting: %+v, %v", p, err)
	}
	between := &meanwhile{InlineStore: store, id: p.Effects[0].Undo.ID, other: func() {
		if _, err := undo.Run(ctx, store, "o", actions(t, charge)); err != nil || calls != 2 {
			t.Fatalf("setting: the other Run: %v after %d calls", err, calls)
		}
	}}
	res, err := undo.Run(ctx, between, "o", actions(t, charge))
	if err != nil || between.other != nil || calls != 2 || !slices.Equal(res.Undone, []string{"charge#0"}) {
		t.Errorf("undone %v, %v, after %d calls to the bank; want charge#0 undone after 2", res.Undone, err, calls)
	}
	if p, err := undo.Plan(ctx, store, "o", actions(t, charge)); err != nil || len(p.Effects) != 1 || !p.Effects[0].Undone {
		t.Errorf("the money went back, and the plan says %+v, %v", p, err)
	}
}

// TestAnUndoIsNeverUndone: undo.Run on the run of an undo is a mistake, and says so.
func TestAnUndoIsNeverUndone(t *testing.T) {
	ctx, store, b := context.Background(), newStore(), &book{}
	charge := act{name: "charge", keyed: true, book: b}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "charge", charge, in) })
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o")); err != nil {
		t.Fatal(err)
	}
	res, err := undo.Run(ctx, store, "o", actions(t, charge))
	if err != nil || len(res.Runs) != 1 {
		t.Fatalf("setting: %+v, %v", res, err)
	}
	if _, err := undo.Run(ctx, store, res.Runs[0].ID, actions(t, charge)); !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "never undone") {
		t.Errorf("the undo of an undo: %v, want ErrMisuse that says why", err)
	}
}
