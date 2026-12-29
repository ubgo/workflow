package workflowtest

import (
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// The child gave back card A and paid with card B. The customer pays A by phone,
// the operator says so and keeps the child as it ended. Then the parent refunds
// what the child returned, card B: that says nothing of card A, and a new child
// would charge it once more.
func TestKeptChargeOfAKeptChild(t *testing.T) {
	onMemory(t, func(s *suite) {
		pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
			for _, card := range []string{"A", "B"} {
				paid, err := do(ctx, "charge", s.keyed("charge"), card)
				if err != nil {
					return "", err
				}
				ref, _ := workflow.LastCall(ctx)
				if _, err := do(ctx, "receipt", s.keyed("receipt"), card); err == nil {
					return paid, nil
				}
				if _, err := do(workflow.Compensating(ctx, ref), "refund", s.keyed("refund"), paid); err != nil {
					return "", err
				}
			}
			return "", errBoom
		})
		order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
			paid, err := workflow.Call(ctx, "pay", pay, in)
			if err != nil {
				return "", err
			}
			ref, _ := workflow.LastCall(ctx)
			if _, err := do(ctx, "ship", s.keyed("ship"), in); err != nil {
				_, uerr := do(workflow.Compensating(ctx, ref), "back", s.keyed("back"), paid)
				return "", errors.Join(err, uerr)
			}
			return paid, nil
		})
		s.world.failNext("receipt", errBoom)
		s.world.failNext("ship", errBoom)
		s.world.failNext("back", errBoom)
		stops(s, order, "o", "7", workflow.StatusFailed)
		s.mustReset("o", journal.ResetRequest{From: "pay#0", KeepDone: true, KeepCompensated: []string{"pay#0", "pay#0/charge#0"}})
		s.world.failNext("ship", errBoom)
		stops(s, order, "o", "7", workflow.StatusFailed)
		if err := s.reset("o", journal.ResetRequest{From: "pay#0"}); err != nil {
			t.Log("asked:", err)
			s.mustReset("o", journal.ResetRequest{From: "pay#0", NextKey: []string{"pay#0"}})
			return
		}
		done(s, order, "o", "7")
		s.equal("charges of card A", s.keys("charge A"), "1 effects, one key")
	})
}
