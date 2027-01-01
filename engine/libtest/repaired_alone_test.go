package libtest_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// refundDesk gives a charge back once it is open, and says a clear no before that.
type refundDesk struct {
	l      *ledger
	isOpen *atomic.Bool
}

func (refundDesk) Name() string { return "refund" }
func (refundDesk) Keyed() bool  { return true }
func (d refundDesk) Run(ctx context.Context, made string) (string, error) {
	if _, ok := workflow.CallKey(ctx); !ok || !d.isOpen.Load() {
		return "", workflow.Permanent(errors.New("the refund desk is closed"))
	}
	d.l.mu.Lock()
	defer d.l.mu.Unlock()
	d.l.back = append(d.l.back, made)
	return "refund of " + made, nil
}

// A detached child was to give a charge back and was refused. Its order went on without it, and
// then a person resets the child alone: now it gives the money back. What it told the order
// before that is old, so an undo of the order must not give the same charge back once more.
func TestARefundThatWasRepairedAloneIsNotMadeAgain(t *testing.T) {
	for _, parent := range []string{"continued as new", "was cancelled"} {
		t.Run(parent, func(t *testing.T) {
			var l ledger
			var isOpen atomic.Bool
			card := service{"card", &l}
			desk := refundDesk{&l, &isOpen}
			giveBack := workflow.Define("repaired-refund", func(ctx workflow.Ctx, made string) (string, error) {
				return workflow.Do(ctx, "refund", desk, made)
			})
			sell := workflow.Define("repaired-sell", func(ctx workflow.Ctx, order string) (string, error) {
				if order == "next" { // with a saved call, so undo does not ask about the body
					return workflow.Run(ctx, "look", func(context.Context) (string, error) { return "all sold", nil }, workflow.ReadOnly())
				}
				made, err := workflow.Do(ctx, "charge", card, order)
				if err != nil {
					return "", err
				}
				charge, _ := workflow.LastCall(ctx)
				if _, err := workflow.Call(workflow.Compensating(ctx, charge), "give-back", giveBack, made, workflow.Detach()); err == nil {
					return "", errors.New("setting: the refund was not refused")
				}
				if parent == "continued as new" {
					return "", workflow.Ref[string, string]("repaired-sell").ContinueAsNew(ctx, "next")
				}
				return "", errors.New("the shop is closed")
			})
			be, actions := undoBackend(t, card)
			ctx, eng := undoEngine(t, be, sell, giveBack)
			sold, err := sell.Start(ctx, eng, "o1")
			if err != nil {
				t.Fatal(err)
			}
			_, err = sold.Result(ctx)
			if isFailed := parent == "was cancelled"; (err != nil) != isFailed {
				t.Fatalf("setting: the order ended with %v", err)
			}
			if err != nil {
				if err := sold.Cancel(ctx); err != nil {
					t.Fatal(err)
				}
			}

			store := be.Inline()
			v, err := store.View(ctx, sold.Ref().ID)
			if err != nil {
				t.Fatal(err)
			}
			links := v.Children
			for _, s := range v.Past {
				links = append(links, s.Children...)
			}
			if len(links) != 1 {
				t.Fatalf("setting: the order has the children %v, want the refund alone", links)
			}
			isOpen.Store(true)
			child := workflow.RunRef{ID: links[0].Run}
			if err := eng.Reset(ctx, child, journal.ResetRequest{From: "refund#0"}); err != nil {
				t.Fatalf("setting: the reset of the child alone: %v", err)
			}
			if _, err := giveBack.Attach(eng, child).Result(ctx); err != nil {
				t.Fatalf("setting: the child after its reset: %v", err)
			}
			if got := l.list(); len(got) != 1 {
				t.Fatalf("setting: the child gave back %v, want the charge", got)
			}

			res, err := undo.Run(ctx, store, sold.Ref().ID, actions)
			if got := l.list(); len(got) != 1 {
				t.Errorf("the charge was given back %d times: %v; undo says %+v, %v", len(got), got, res, err)
			}
			wantChargeAsked(t, err)
		})
	}
}

// wantChargeAsked holds that the undo refused, and asks a person about the charge alone.
func wantChargeAsked(t *testing.T, err error) {
	t.Helper()
	var open *undo.NotCoveredError
	if !errors.As(err, &open) || len(open.Keys) != 1 || !strings.HasSuffix(open.Keys[0], "charge#0") {
		t.Errorf("the undo says %v; want a refusal that names the charge alone", err)
	}
}

// entry writes the refund into the books, until they are closed.
type entry struct{ isClosed *atomic.Bool }

func (entry) Name() string { return "entry" }
func (entry) Keyed() bool  { return true }
func (e entry) Run(_ context.Context, made string) (string, error) {
	if e.isClosed.Load() {
		return "", workflow.Permanent(errors.New("the books are closed"))
	}
	return "entry of " + made, nil
}

// A detached child gave a charge back, and wrote that down. Its order went on, and then a
// person resets the child alone from the second step. That fails now, so the child takes its
// own refund back: the charge stands again. An undo of the order must not pass over it as
// given back.
func TestARefundThatItsOwnChildTookBackIsNoRefund(t *testing.T) {
	for _, parent := range []string{"continued as new", "was cancelled"} {
		t.Run(parent, func(t *testing.T) {
			var l ledger
			var isOpen, isClosed atomic.Bool
			isOpen.Store(true)
			card, desk := service{"card", &l}, refundDesk{&l, &isOpen}
			giveBack := workflow.Define("noted-refund", func(ctx workflow.Ctx, made string) (string, error) {
				if _, err := workflow.Do(ctx, "refund", desk, made); err != nil {
					return "", err
				}
				refund, _ := workflow.LastCall(ctx)
				_, err := workflow.Do(ctx, "entry", entry{&isClosed}, made)
				if err != nil {
					_, again := workflow.Do(workflow.Compensating(ctx, refund), "charge-again", card, made)
					err = errors.Join(err, again)
				}
				return "", err
			})
			sell := workflow.Define("noted-sell", func(ctx workflow.Ctx, order string) (string, error) {
				if order == "next" { // with a saved call, so undo does not ask about the body
					return workflow.Run(ctx, "look", func(context.Context) (string, error) { return "all sold", nil }, workflow.ReadOnly())
				}
				made, err := workflow.Do(ctx, "charge", card, order)
				if err != nil {
					return "", err
				}
				charge, _ := workflow.LastCall(ctx)
				if _, err := workflow.Call(workflow.Compensating(ctx, charge), "give-back", giveBack, made, workflow.Detach()); err != nil {
					return "", err
				}
				if parent == "continued as new" {
					return "", workflow.Ref[string, string]("noted-sell").ContinueAsNew(ctx, "next")
				}
				return "", errors.New("the shop is closed")
			})
			be, actions := undoBackend(t, card)
			ctx, eng := undoEngine(t, be, sell, giveBack)
			sold, err := sell.Start(ctx, eng, "o1")
			if err != nil {
				t.Fatal(err)
			}
			_, err = sold.Result(ctx)
			if isFailed := parent == "was cancelled"; (err != nil) != isFailed {
				t.Fatalf("setting: the order ended with %v", err)
			}
			if err != nil {
				if err := sold.Cancel(ctx); err != nil {
					t.Fatal(err)
				}
			}
			store := be.Inline()
			// The setting: as long as the child rests, the charge counts as given back.
			if plan, err := undo.Plan(ctx, store, sold.Ref().ID, actions); err != nil || len(plan.Effects) != 0 {
				t.Fatalf("setting: before the reset the plan is %+v, %v", plan, err)
			}

			v, err := store.View(ctx, sold.Ref().ID)
			if err != nil {
				t.Fatal(err)
			}
			links := v.Children
			for _, s := range v.Past {
				links = append(links, s.Children...)
			}
			if len(links) != 1 {
				t.Fatalf("setting: the order has the children %v, want the refund alone", links)
			}
			isClosed.Store(true)
			child := workflow.RunRef{ID: links[0].Run}
			if err := eng.Reset(ctx, child, journal.ResetRequest{From: "entry#0"}); err != nil {
				t.Fatalf("setting: the reset of the child alone: %v", err)
			}
			if _, err := giveBack.Attach(eng, child).Result(ctx); err == nil {
				t.Fatal("setting: the child ended well after its reset")
			}
			kid, err := store.View(ctx, child.ID)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.ContainsFunc(kid.Records, func(r journal.Record) bool { return r.Key == "charge-again#0" && r.Status == journal.StatusDone }) {
				t.Fatalf("setting: the child did not take its refund back: %+v", kid.Records)
			}

			res, err := undo.Run(ctx, store, sold.Ref().ID, actions)
			if len(res.Undone) != 0 {
				t.Errorf("undone %v, want nothing", res.Undone)
			}
			wantChargeAsked(t, err)
		})
	}
}
