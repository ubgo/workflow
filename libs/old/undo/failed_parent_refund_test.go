package undo_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/undo"
)

// The card charges, may not give the charge back itself, and ends done. The parcel gives
// the card's call back, of which nobody can say whether it was for that charge too, and then
// fails. Whoever gives the failed parcel back gives back all that it left, the charge too:
// undo asks a person, and does not pay it a second time.
func TestAGiveBackOfAFailedParentReachesBelowItsOwn(t *testing.T) {
	for name, c := range map[string]struct{ parcelGives, orderGives, refused bool }{
		"nobody above gives back":       {false, false, false},
		"the parcel alone":              {true, false, true}, // the card may have told it of the charge
		"the order alone":               {false, true, true},
		"the parcel and then the order": {true, true, true},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, b := context.Background(), &book{}
			charge := act{name: "charge", keyed: true, book: b}
			giveBack := func(ctx workflow.Ctx, id string, act act) error {
				call, _ := workflow.LastCall(ctx)
				_, err := workflow.Do(workflow.Compensating(ctx, call), id, act, "x")
				return err
			}
			card := workflow.Define("card", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
					return "", err
				}
				no := func(string) error { return workflow.Permanent(errors.New("no refund")) }
				if err := giveBack(ctx, "own-refund", act{name: "refund", keyed: true, fail: no}); err == nil {
					return "", errors.New("setting: the card gave it back")
				}
				return "", nil
			})
			parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := workflow.Call(ctx, "card", card, in); err != nil {
					return "", err
				}
				if c.parcelGives {
					if err := giveBack(ctx, "refund", act{name: "refund", keyed: true}); err != nil {
						return "", err
					}
				}
				return "", errors.New("no courier")
			})
			order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				_, err := workflow.Call(ctx, "parcel", parcel, in)
				if err == nil {
					return "", errors.New("setting: the parcel did not fail")
				}
				if c.orderGives {
					if berr := giveBack(ctx, "refund-all", act{name: "refund", keyed: true}); berr != nil {
						return "", berr
					}
				}
				return "", err
			})
			store := newStore()
			if _, err := workflow.RunInline(ctx, order, "o1", workflow.Store(store), workflow.RunIDOf("o")); err == nil {
				t.Fatal("setting: the order did not fail")
			}
			res, err := undo.Run(ctx, store, "o", actions(t, charge))
			var not *undo.NotCoveredError
			refused := errors.As(err, &not) && slices.Equal(not.Keys, []string{"parcel#0/card#0/charge#0"})
			if !refused && err != nil {
				t.Fatal(err)
			}
			if refused != c.refused || (len(b.list()) == 1) == c.refused {
				t.Errorf("undone %v, %v; want it refused %v", res.Undone, err, c.refused)
			}
		})
	}
}
