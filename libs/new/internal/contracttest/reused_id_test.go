package contracttest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/undo"
)

// refundOf is the refund that a flow makes itself. It fails at the till when that is down.
type refundOf struct{ b *till }

func (refundOf) Name() string { return "refund" }
func (refundOf) Keyed() bool  { return true }
func (r refundOf) Run(ctx context.Context, id string) (string, error) {
	return "", r.b.Undo(ctx, "", id)
}

// asked is a till that notes when it is asked to give back: after the undo marked the order, and
// before the undo run is over.
type asked struct {
	*till
	isDown bool // it gets no answer before anything was done
	when   *time.Time
}

func (a asked) Undo(ctx context.Context, in, id string) error {
	*a.when = time.Now()
	if a.isDown {
		return errors.New("the till is down")
	}
	return a.till.Undo(ctx, in, id)
}

// endAndDelete cancels the order, does what is done between, and deletes n of the runs that are older than
// the time which that gives back, zero for the end of the order: all that ended later stays, as with a
// prune of what is older than a month.
func endAndDelete(t *testing.T, db *memory.Backend, n int, between func() time.Time) {
	t.Helper()
	ctx := t.Context()
	if _, err := db.Cancel(ctx, "o"); err != nil {
		t.Fatal(err)
	}
	ended := time.Now()
	if at := between(); !at.IsZero() {
		ended = at
	}
	if _, err := db.Prune(ctx, backend.PruneRequest{Before: ended, N: n}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Inline().View(ctx, "o"); !errors.Is(err, journal.ErrNotFound) {
		t.Fatalf("setting: the order is not deleted: %v", err)
	}
}

// An order is over, undone and deleted, and another order begins under its id. It charges and is undone
// too. Each of the two payments is back once: what an undo of the old order did, or failed to do, says
// nothing of the new one.
func TestAnOrderUnderAnOldIDHasItsOwnPaymentBack(t *testing.T) {
	for _, keyed := range []bool{true, false} {
		for _, deep := range []bool{false, true} { // a child makes the payment
			for _, first := range []string{"done", "failed", "after the prune"} { // the undo of the old order
				name := fmt.Sprintf("keyed %v, by a child %v, the undo of the old one %s", keyed, deep, first)
				t.Run(name, func(t *testing.T) { holdOldID(t, keyed, deep, first) })
			}
		}
	}
}

func holdOldID(t *testing.T, keyed, deep bool, first string) {
	ctx, db := t.Context(), memory.New()
	st := db.Inline()
	b := &till{isKeyed: keyed, at: func() (int, int) { return 1, 1 }}
	pay := func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", b, in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errNoCourier)
	}
	order := workflow.Define("order", pay)
	if deep {
		kid := workflow.Define("pay", pay)
		order = workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "pay", kid, in) })
	}
	play := func() {
		if _, err := workflow.RunInline(ctx, order, "42", workflow.Store(st), workflow.RunIDOf("o")); err == nil {
			t.Fatal("setting: the order did not fail")
		}
	}
	undoNow := func(act workflow.Action[string, string]) error {
		u, ok := undo.Undoable[string, string](act)
		if !ok {
			t.Fatal("setting: the charge has no undo")
		}
		res, err := undo.Run(ctx, st, "o", []undo.Action{u})
		b.note(fmt.Sprintf("undone %v, %v", res.Undone, err))
		return err
	}
	play()
	endAndDelete(t, db, 1000, func() (when time.Time) { // the order ages from its undo, whose run stays
		if first == "after the prune" {
			return when
		}
		isDown := first == "failed"
		if err := undoNow(asked{b, isDown, &when}); (err != nil) != isDown {
			t.Fatalf("setting: the undo of the old order: %v, and the till is down %v", err, isDown)
		}
		return when
	})
	b.note("the order is deleted, and its id begins another one")
	play()
	if len(b.has) != 2 {
		t.Fatalf("setting: %d payments, want one of each order\n%s", len(b.has), strings.Join(b.log, "\n"))
	}
	old := b.has[0].back
	if err := undoNow(b); err != nil {
		t.Errorf("the undo of the new order: %v", err)
	}
	if b.has[1].back != 1 {
		t.Errorf("the payment of the new order was given back %d times, want once", b.has[1].back)
	}
	if b.has[0].back != old {
		t.Errorf("the undo of the new order moved the payment of the old one: back %d times, and it was %d", b.has[0].back, old)
	}
	if t.Failed() {
		t.Log(strings.Join(b.log, "\n"))
	}
}

// An order gave back what its child had paid, and was deleted. Another order has its id, and never
// started that child. Who undoes the old child alone must not give the payment back once more: nobody
// knows what the old order did.
func TestAChildOfADeletedOrderIsNotUndoneBesideANewOne(t *testing.T) {
	for _, isUsed := range []bool{false, true} {
		for _, calls := range []bool{false, true} { // the new order calls a child of its own at the same place
			if calls && !isUsed {
				continue
			}
			t.Run(fmt.Sprintf("the id is used again %v, it calls a child %v", isUsed, calls), func(t *testing.T) {
				ctx, db := t.Context(), memory.New()
				st := db.Inline()
				b := &till{isKeyed: true, at: func() (int, int) { return 1, 1 }}
				pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
					if _, err := workflow.Do(ctx, "charge", b, in); err != nil {
						return "", err
					}
					return "", workflow.Permanent(errNoCourier)
				})
				order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
					if in == "small" && !calls {
						return "", errNoCourier
					}
					_, err := workflow.Call(ctx, "pay", pay, in)
					paid, _ := workflow.LastCall(ctx)
					if _, backErr := workflow.Do(workflow.Compensating(ctx, paid), "refund", refundOf{b}, fmt.Sprint(len(b.has)-1)); backErr != nil {
						return "", backErr
					}
					return "", err
				})
				play := func(in string) {
					if _, err := workflow.RunInline(ctx, order, in, workflow.Store(st), workflow.RunIDOf("o")); err == nil {
						t.Fatal("setting: the order did not fail")
					}
				}
				play("42")
				v, err := st.View(ctx, "o")
				if err != nil || len(v.Children) != 1 || b.has[0].back != 1 {
					t.Fatalf("setting: %v, children %v, back %d times", err, v.Children, b.has[0].back)
				}
				endAndDelete(t, db, 1, func() time.Time { return time.Time{} }) // the prune is cut off before it comes to the child
				kid := v.Children[0].Run
				if _, err := st.View(ctx, kid); err != nil {
					t.Fatalf("setting: the child went with its order: %v", err)
				}
				if isUsed {
					play("small")
				}
				act, _ := undo.Undoable[string, string](b)
				res, err := undo.Run(ctx, st, kid, []undo.Action{act})
				if err == nil {
					t.Errorf("the undo of the old child alone is not refused: undone %v", res.Undone)
				}
				if slices.ContainsFunc(b.has, func(p *tillPayment) bool { return p.back > 1 }) {
					t.Errorf("the payment of the old child was given back twice\n%s", strings.Join(b.log, "\n"))
				}
			})
		}
	}
}
