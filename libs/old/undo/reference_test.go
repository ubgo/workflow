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

// refBank keeps each charge with the reference that the order gave it, and finds them by it.
type refBank struct {
	charges []string       // the references, in the order of the charges
	backs   map[int]int    // how often each charge was given back
	byKey   map[string]int // the charge of each key
	silent  bool           // the next answer to a charge is lost
}

type chargeByRef struct{ bank *refBank }

func (chargeByRef) Name() string  { return "charge" }
func (chargeByRef) Keyed() bool   { return true }
func (chargeByRef) CanUndo() bool { return true }

func (c chargeByRef) Run(ctx context.Context, ref string) (int, error) {
	key, _ := workflow.CallKey(ctx)
	n, ok := c.bank.byKey[key]
	if !ok {
		n = len(c.bank.charges)
		c.bank.charges, c.bank.byKey[key] = append(c.bank.charges, ref), n
	}
	if c.bank.silent {
		return 0, errors.New("no answer")
	}
	return n, nil
}

func (c chargeByRef) Undo(_ context.Context, _ string, n int) error {
	c.bank.backs[n]++
	return nil
}

// refundByRef gives back all that the bank finds under the reference.
type refundByRef struct{ bank *refBank }

func (refundByRef) Name() string { return "refund" }
func (refundByRef) Keyed() bool  { return true }

func (r refundByRef) Run(ctx context.Context, ref string) (string, error) {
	_, _ = workflow.CallKey(ctx)
	for n, of := range r.bank.charges {
		if of == ref && r.bank.backs[n] == 0 {
			r.bank.backs[n]++
		}
	}
	return "back", nil
}

// An order pays, and a person resets it with NextKey while that charge stands. The new charge
// gets no answer, so the flow gives back what the bank finds under the order's id, which is both.
// The run knows of one. The plan of the reset warns of it, and with the older charge in Skip, as
// the doc of NextKey says, an undo gives nothing back once more.
func TestARefundByAReferenceGivesBackTheReplacedChargeToo(t *testing.T) {
	ctx, store := context.Background(), newStore()
	bank := &refBank{backs: map[int]int{}, byKey: map[string]int{}}
	fl := workflow.Define("order", func(ctx workflow.Ctx, id string) (string, error) {
		_, err := workflow.Do(ctx, "charge", chargeByRef{bank}, id)
		if err == nil {
			return "", workflow.Permanent(errors.New("no courier"))
		}
		charged, _ := workflow.LastCall(ctx)
		_, failed := workflow.Do(workflow.Compensating(ctx, charged), "refund", refundByRef{bank}, id)
		return "", errors.Join(err, failed)
	})
	opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}
	if _, err := workflow.RunInline(ctx, fl, "order-7", opts...); err == nil || len(bank.charges) != 1 {
		t.Fatalf("setting: attempt 1: %v, charges %v", err, bank.charges)
	}
	v, err := store.View(ctx, "o")
	if err != nil {
		t.Fatal(err)
	}
	read := func(id journal.RunID) (journal.View, error) { return store.View(ctx, id) }
	plan, err := journal.PlanReset(v, journal.ResetRequest{From: "charge#0", NextKey: []string{"charge#0"}}, read)
	if err != nil {
		t.Fatal(err)
	}
	warns := func(note string) bool {
		return strings.Contains(note, "NextKey gives charge#0 a new key, and the call is done already") && strings.Contains(note, "settle the old one before this reset")
	}
	if !slices.ContainsFunc(plan.Notes, warns) {
		t.Errorf("the plan says nothing of a refund by the order's id: %q", plan.Notes)
	}
	bank.silent = true
	if _, err := workflow.RunInline(ctx, fl, "order-7", append(opts, workflow.ResetFrom("charge#0"), workflow.NextKey("charge#0"))...); err == nil {
		t.Fatal("setting: attempt 2 is done")
	}
	if len(bank.charges) != 2 || bank.backs[0] != 1 || bank.backs[1] != 1 {
		t.Fatalf("setting: charges %v, given back %v, want two charges, each given back once", bank.charges, bank.backs)
	}
	list := []undo.Action{first(undo.Undoable(chargeByRef{bank}))}
	if p, err := undo.Plan(ctx, store, "o", list); err != nil || len(p.Effects) != 1 || p.Effects[0].Key != "a1/charge#0" {
		t.Fatalf("the run knows of no refund of the older charge: %+v, %v", p, err)
	}
	res, err := undo.Run(ctx, store, "o", list, undo.Skip("a1/charge#0"))
	if err != nil || len(res.Undone) != 0 || bank.backs[0] != 1 || bank.backs[1] != 1 {
		t.Fatalf("undone %v, %v; given back %v, want each once", res.Undone, err, bank.backs)
	}
}

func first(a undo.Action, _ bool) undo.Action { return a }
