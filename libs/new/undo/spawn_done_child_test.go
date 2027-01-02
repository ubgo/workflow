package undo_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// A parcel pays two suppliers, each in a run of its own, goes on when one of them fails, and ends
// done. The order then gives the parcel back, by what its result says. A payment of the supplier
// that failed is not in that result, so nobody knows whether it is back. It is the same whether the
// parcel made the two with Call or with Spawn: a Spawn is saved as done once its runs exist, which
// says nothing of how they ended.
func TestARefundOfADoneChildSaysNothingOfAFailedRunBelowIt(t *testing.T) {
	type suppliers = workflow.Flow[string, string]
	group := func(read func(ctx workflow.Ctx, g workflow.Group[string]) error, opts ...workflow.SpawnOption) func(workflow.Ctx, suppliers) error {
		return func(ctx workflow.Ctx, supplier suppliers) error {
			g, err := workflow.Spawn(ctx, "suppliers", supplier, []string{"panels", "roof"}, opts...)
			if err != nil {
				return err
			}
			return read(ctx, g)
		}
	}
	makes := map[string]func(ctx workflow.Ctx, supplier suppliers) error{
		"Call": func(ctx workflow.Ctx, supplier suppliers) error {
			for _, who := range []string{"panels", "roof"} {
				_, _ = workflow.Call(ctx, "supplier-"+who, supplier, who)
			}
			return nil
		},
		"Spawn": group(func(ctx workflow.Ctx, g workflow.Group[string]) error {
			_, err := workflow.Wait(ctx, "all", g.Done())
			return err
		}),
		"Spawn, each by itself": group(func(ctx workflow.Ctx, g workflow.Group[string]) error {
			for range g.Size() {
				if _, err := workflow.Wait(ctx, "one", g.Ended()); err != nil {
					return err
				}
			}
			return nil
		}, workflow.ReportEach()),
	}
	roofs := map[string]struct {
		pays  error // what the provider says to the payment for the roof
		fails bool  // the run for the roof fails after it
		open  bool  // nobody knows whether that payment is back
	}{
		"both are done":               {nil, false, false},
		"the roof paid and failed":    {nil, true, true},
		"the roof got no answer":      {errors.New("no reply"), true, true},
		"the roof was refused by all": {workflow.Permanent(errors.New("no money")), true, false},
	}
	for by, make := range makes {
		for name, roof := range roofs {
			t.Run(by+", "+name, func(t *testing.T) {
				ctx, store, b := context.Background(), newStore(), &book{}
				pay, refund := act{name: "pay", keyed: true, book: b}, act{name: "refund", keyed: true}
				supplier := workflow.Define("supplier", func(ctx workflow.Ctx, who string) (string, error) {
					pay := pay
					if who == "roof" && roof.pays != nil {
						pay.fail = func(string) error { return roof.pays }
					}
					paid, err := workflow.Do(ctx, "pay", pay, who)
					if err == nil && who == "roof" && roof.fails {
						return "", errors.New("the roof comes too late")
					}
					return paid, err
				})
				parcel := workflow.Define("parcel", func(ctx workflow.Ctx, _ string) (string, error) { return "sent", make(ctx, supplier) })
				order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
					if _, err := workflow.Call(ctx, "parcel", parcel, in); err != nil {
						return "", fmt.Errorf("setting: the parcel failed: %w", err)
					}
					sent, _ := workflow.LastCall(ctx)
					if _, err := workflow.Do(workflow.Compensating(ctx, sent), "refund", refund, in); err != nil {
						return "", err
					}
					return "", workflow.Permanent(errors.New("no courier"))
				})
				_, failed := workflow.RunInline(ctx, order, "o1", workflow.Store(store), workflow.RunIDOf("o"))
				if failed == nil || !strings.HasPrefix(failed.Error(), "no courier") {
					t.Fatalf("setting: the order ended with %v", failed)
				}
				var runs []string // the setting, for a person who reads a failure
				var words []journal.Undone
				read := func(id journal.RunID) (journal.View, error) {
					v, err := store.View(ctx, id)
					runs = append(runs, fmt.Sprintf("%s %s", id, v.Status))
					return v, err
				}
				if err := journal.Standings(read, "o", func(s journal.Standing) error {
					if s.Record.Key == "pay#0" {
						words = append(words, s.Word)
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if got := slices.Contains(words, journal.UndoneUnknown); got != roof.open || !roof.open && slices.Contains(words, "") {
					t.Errorf("Standings says %q of the payments, want one in doubt: %v; runs %v", words, roof.open, runs)
				}
				if says := strings.Contains(failed.Error(), "may still stand: "); says != roof.open || workflow.IsPermanent(failed) == roof.open {
					t.Errorf("the error of the order is %q, permanent %v; want a payment in doubt: %v; runs %v", failed, workflow.IsPermanent(failed), roof.open, runs)
				}
				_, err := undo.Run(ctx, store, "o", actions(t, pay))
				var open *undo.NotCoveredError
				isOne := errors.As(err, &open) && len(open.Keys) == 1 && strings.HasSuffix(open.Keys[0], "/pay#0")
				if isOne != roof.open || !roof.open && err != nil {
					t.Errorf("undo says %v; want a refusal that names the payment for the roof alone: %v", err, roof.open)
				}
				if len(b.list()) != 0 {
					t.Errorf("undo gave back %v, and the refund of the order covers it, or may", b.list())
				}
			})
		}
	}
}
