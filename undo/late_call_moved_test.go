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

// How attempt 2 of an order of payItems fails to send the payment of an item.
const (
	childTooLate = "the time of the child was over"
	notSealed    = "the codec refused the input"
)

// payItems runs an order that pays each item, each attempt in the order it names. Attempt 2
// sends nothing for the item unsent, and with refunds the flow gives back what an earlier
// attempt did of it, linked to the call that was not sent. It returns what the flow heard of
// each item in attempt 2.
func payItems(t *testing.T, store testStore, how string, charge act, refund *act, unsent string, attempts [2][]string) (journal.InlineStore, map[string]error) {
	t.Helper()
	ctx, attempt, heard := context.Background(), 0, map[string]error{}
	var closed error
	sealing := journal.WithCodec(store, closedVault{closed: &closed, at: "pay#1"})
	if slices.Index(attempts[1], unsent) == 0 {
		sealing = journal.WithCodec(store, closedVault{closed: &closed, at: "pay#0"})
	}
	pay := workflow.Define("pay", func(ctx workflow.Ctx, item string) (string, error) {
		return workflow.Do(ctx, "charge", sendsKey{charge}, item)
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
		for _, item := range attempts[attempt] {
			var err error
			isUnsent := attempt == 1 && item == unsent
			switch {
			case how == notSealed:
				if closed = nil; isUnsent {
					closed = workflow.Permanent(errors.New("the vault is closed"))
				}
				_, err = workflow.Do(ctx, "pay", sendsKey{charge}, item)
				closed = nil
			case isUnsent:
				_, err = workflow.Call(ctx, "pay", pay, item, workflow.Timeout(-1))
			default:
				_, err = workflow.Call(ctx, "pay", pay, item)
			}
			if heard[item] = err; err == nil {
				continue
			}
			if refund != nil {
				call, _ := workflow.LastCall(ctx)
				if _, rerr := workflow.Do(workflow.Compensating(ctx, call), "refund", sendsKey{*refund}, item); rerr != nil {
					return "", errors.Join(err, rerr)
				}
			}
			return "", err
		}
		return "", errors.New("no courier")
	})
	for i := range attempts {
		attempt = i
		opts := []workflow.InlineOption{workflow.Store(sealing), workflow.RunIDOf("o")}
		if i > 0 {
			opts = append(opts, workflow.ResetFrom("pay#0"))
		}
		_, err := workflow.RunInline(ctx, fl, "o1", opts...)
		if v, verr := sealing.View(ctx, "o"); err == nil || verr != nil || v.Attempt != i+1 || v.Status != journal.RunFailed {
			t.Fatalf("setting: attempt %d runs and fails: %+v, %v, %v", i+1, v.Status, err, verr)
		}
	}
	return sealing, heard
}

// Attempt 1 pays. After a reset the order comes to the same item and sends nothing for it. The
// flow hears that an earlier attempt paid it, gives it back and links that to the call that was
// not sent. Undo asks a person about that payment, wherever in its calls attempt 2 came to the
// item, and never gives it back once more by itself. What else was paid, it gives back once.
func TestARefundAfterACallThatSentNothingIsOfTheOlderPaymentAtAnyPlace(t *testing.T) {
	for _, how := range []string{childTooLate, notSealed} {
		for name, c := range map[string]struct {
			attempts [2][]string
			others   []string // what undo gives back once the person said that A is settled
		}{
			"at the same place":              {[2][]string{{"A"}, {"A"}}, nil},
			"after an item that is new":      {[2][]string{{"A"}, {"C", "A"}}, []string{"charge:C=charge(C)"}},
			"where another item was before":  {[2][]string{{"A", "B"}, {"B", "A"}}, []string{"charge:B=charge(B)"}},
			"before the one that was before": {[2][]string{{"B", "A"}, {"A"}}, []string{"charge:B=charge(B)"}},
		} {
			t.Run(how+", "+name, func(t *testing.T) {
				ctx, b, back := context.Background(), &book{}, []string{}
				charge := act{name: "charge", keyed: true, book: b}
				refund := act{name: "refund", keyed: true, fail: func(item string) error { back = append(back, item); return nil }}
				store, heard := payItems(t, newStore(), how, charge, &refund, "A", c.attempts)
				if heard["A"] == nil || !strings.Contains(heard["A"].Error(), "an earlier attempt did it") || !slices.Equal(back, []string{"A"}) {
					t.Fatalf("setting: the flow hears that A was paid, and gives it back: %v, %v", heard["A"], back)
				}
				_, err := undo.Run(ctx, store, "o", actions(t, charge))
				var asks *undo.NotCoveredError
				if !errors.As(err, &asks) || len(b.list()) != 0 {
					t.Fatalf("undo gave back %v and says %v, want it to ask about A", b.list(), err)
				}
				if c.attempts[1][0] == "A" && len(c.attempts[0]) > 1 {
					return // the flow was told of B too, which had that place: undo asks about both
				}
				if _, err := undo.Run(ctx, store, "o", actions(t, charge), undo.Skip(asks.Keys...)); err != nil {
					t.Fatalf("undo asks about %q, and passes over them: %v", asks.Keys, err)
				}
				if !slices.Equal(b.list(), c.others) {
					t.Errorf("after the person settled %q undo gave back %v, want %v", asks.Keys, b.list(), c.others)
				}
			})
		}
	}
}

// Attempt 1 pays A and B. Attempt 2 comes to B first, and sends nothing for A. NextKey with the
// place of A in attempt 2 is a new key for A, and B keeps its own: else B pays a second time.
func TestNextKeyOfACallThatSentNothingIsForWhatItMeant(t *testing.T) {
	for _, how := range []string{childTooLate, notSealed} {
		t.Run(how, func(t *testing.T) {
			store, _ := payItems(t, newStore(), how, act{name: "charge", keyed: true, book: &book{}}, nil, "A", [2][]string{{"A", "B"}, {"B", "A"}})
			read := func(id journal.RunID) (journal.View, error) { return store.View(context.Background(), id) }
			v, err := read("o")
			if err != nil {
				t.Fatal(err)
			}
			request := map[string]string{} // by place in attempt 1: pay#0 is A, pay#1 is B
			for _, r := range v.Past[0].Records {
				request[r.Key] = r.Request
			}
			a := request["pay#0"]
			unsent := slices.IndexFunc(v.Records, func(r journal.Record) bool {
				return r.Key == "pay#1" && r.Request == "" && r.Status == journal.StatusFailed
			})
			if a == "" || unsent < 0 || v.Records[unsent].Meant != a {
				t.Fatalf("setting: attempt 2 sent nothing for A, and says that it meant it: %v, %+v", request, v.Records)
			}
			plan, err := journal.PlanReset(v, journal.ResetRequest{From: "pay#0", NextKey: []string{"pay#1"}}, read)
			if err != nil || !slices.Equal(plan.Raises, []string{a}) {
				t.Errorf("NextKey raises %v, want %s alone: %v, notes %q", plan.Raises, a, err, plan.Notes)
			}
			// Without it the next attempt asks for A again under its own key, and the plan shows that.
			plan, err = journal.PlanReset(v, journal.ResetRequest{From: "pay#0"}, read)
			if err != nil || len(plan.Raises) > 0 {
				t.Errorf("a plain reset raises %v: %v", plan.Raises, err)
			}
			if i := slices.IndexFunc(plan.Again, func(c journal.PlannedCall) bool { return c.Key == "pay#1" }); how == notSealed && (i < 0 || plan.Again[i].NewKey != a) {
				t.Errorf("the plan says %+v of pay#1, want the key %s", plan.Again, a)
			}
		})
	}
}

// An item that no attempt paid, and for which nothing was sent, has no key to replace, whatever
// an older attempt had at its place.
func TestNextKeyOfACallThatNobodySentIsRefused(t *testing.T) {
	store, _ := payItems(t, newStore(), childTooLate, act{name: "charge", keyed: true, book: &book{}}, nil, "N", [2][]string{{"A", "B"}, {"A", "N"}})
	read := func(id journal.RunID) (journal.View, error) { return store.View(context.Background(), id) }
	v, err := read("o")
	if err != nil {
		t.Fatal(err)
	}
	_, err = journal.PlanReset(v, journal.ResetRequest{From: "pay#0", NextKey: []string{"pay#1"}}, read)
	if !errors.Is(err, journal.ErrMisuse) || !strings.Contains(err.Error(), "its key is not used yet") {
		t.Errorf("%v, want it refused: nobody has sent that", err)
	}
}
