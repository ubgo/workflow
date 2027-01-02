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

// An order books and pays three suppliers, each in a child of one Spawn. The town says no,
// so each child cancels its booking and gets its payment back. The third fails at the
// payment, and once all have ended no reset finishes its work: not of the child, whose end
// the order took, and not of the order, since that child gave its booking back. The refusal
// names undo.Run, and that does finish it, on the order or on the child alone: it gives back
// what is left and nothing twice. A child that had given back nothing and got a clear no is
// started again by a reset of the order from the Spawn.
func TestAChildOfASpawnThatStoppedInTheMiddleOfGivingBack(t *testing.T) {
	no, lost := workflow.Permanent(errors.New("the account is closed")), errors.New("no reply")
	for name, c := range map[string]struct {
		err    error // of the third refund
		skip   bool  // a person asked the supplier, and names the payment
		child  bool  // undo the child alone
		undone []string
		over   bool // Run refuses over the third payment
		resets bool // the children have no booking, so the third gave nothing back
	}{
		"the order, after a no":              {err: no, undone: []string{"pay", "permit"}},
		"the order, and nobody knows":        {err: lost, over: true},
		"the order, a person asked":          {err: lost, skip: true, undone: []string{"permit"}},
		"the order, with no booking":         {err: no, resets: true, undone: []string{"pay", "permit"}},
		"the child alone, after a no":        {err: no, child: true, undone: []string{"pay"}},
		"the child alone, and nobody knows":  {err: lost, child: true, over: true},
		"the child alone, and a person asks": {err: lost, child: true, skip: true},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, b, store := context.Background(), &book{}, newStore()
			permit, pay := act{name: "permit", keyed: true, book: b}, act{name: "pay", keyed: true, book: b}
			reserve, cancel := act{name: "reserve", keyed: true, book: b}, act{name: "cancel", keyed: true}
			credit := act{name: "credit", keyed: true, fail: func(supplier string) error {
				if supplier == "roof" {
					return c.err
				}
				return nil
			}}
			supply := workflow.Define("supply", func(ctx workflow.Ctx, supplier string) (string, error) {
				var booked workflow.CallRef
				if !c.resets {
					if _, err := workflow.Do(ctx, "reserve", reserve, supplier); err != nil {
						return "", err
					}
					booked, _ = workflow.LastCall(ctx)
				}
				if _, err := workflow.Do(ctx, "pay", pay, supplier); err != nil {
					return "", err
				}
				paid, _ := workflow.LastCall(ctx)
				if !c.resets {
					if _, err := workflow.Do(workflow.Compensating(ctx, booked), "cancel", cancel, supplier); err != nil {
						return "", err
					}
				}
				if _, err := workflow.Do(workflow.Compensating(ctx, paid), "credit", credit, supplier); err != nil {
					return "", err
				}
				return "given back", nil
			})
			order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := workflow.Do(ctx, "permit", permit, in); err != nil {
					return "", err
				}
				g, err := workflow.Spawn(ctx, "supply", supply, []string{"panels", "scaffold", "roof"})
				if err != nil {
					return "", err
				}
				if _, err := workflow.Wait(ctx, "all", g.Done()); err != nil {
					return "", err
				}
				return "", errors.New("the town said no")
			})
			if _, err := workflow.RunInline(ctx, order, "o1", workflow.Store(store), workflow.RunIDOf("o")); err == nil {
				t.Fatal("setting: the order did not fail")
			}
			read := func(run journal.RunID) (journal.View, error) { return store.View(ctx, run) }
			top, err := read("o")
			if err != nil {
				t.Fatal(err)
			}
			var failed journal.RunID
			var item string
			for _, l := range top.Children {
				kid, err := read(l.Run)
				if err != nil {
					t.Fatal(err)
				}
				if kid.Status == journal.RunFailed {
					failed, item = l.Run, "supply#0/"+journal.ItemName(l.Identity)+"/"
				}
			}
			kid, err := read(failed)
			if err != nil {
				t.Fatalf("setting: no child failed: %v", err)
			}

			if _, err := journal.PlanReset(kid, journal.ResetRequest{From: "credit#0"}, read); err == nil || !strings.Contains(err.Error(), "reset the parent from supply#0") {
				t.Errorf("a reset of the child alone: %v", err)
			}
			_, err = journal.PlanReset(top, journal.ResetRequest{From: "supply#0", KeepDone: true}, read)
			var forward *journal.ForwardError
			switch {
			case c.resets && err != nil:
				t.Errorf("a reset of the order: %v", err)
			case !c.resets && (!errors.As(err, &forward) || !strings.Contains(err.Error(), "call undo.Run on this one")):
				t.Errorf("a reset of the order is not refused with the way on: %v", err)
			}

			target, prefix := journal.RunID("o"), item
			if c.child {
				target, prefix = failed, ""
			}
			var opts []undo.Option
			if c.skip {
				opts = append(opts, undo.Skip(prefix+"pay#0"))
			}
			passed := 5 // three bookings and two payments
			if c.child {
				passed = 1
			} else if c.resets {
				passed = 2
			}
			for range 2 { // the second round gives nothing back again
				res, err := undo.Run(ctx, store, target, actions(t, permit, reserve, pay), opts...)
				if c.over {
					var not *undo.NotCoveredError
					if !errors.As(err, &not) || !slices.Equal(not.Keys, []string{prefix + "pay#0"}) {
						t.Fatalf("Run: %v, want it refused over %s", err, prefix+"pay#0")
					}
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				if len(res.GivenBack) != passed {
					t.Errorf("passed over %+v, want the %d that the children gave back", res.GivenBack, passed)
				}
			}
			want := map[string]string{"pay": "pay:roof=pay(roof)", "permit": "permit:o1=permit(o1)"}
			var all []string
			for _, u := range c.undone {
				all = append(all, want[u])
			}
			if !slices.Equal(b.list(), all) {
				t.Errorf("gave back %v, want %v", b.list(), all)
			}
		})
	}
}
