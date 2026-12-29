package workflowtest

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// The three faults that the story of suite_interact_kept.go found. Each test
// fails until its fault is fixed; InteractOpenEnv goes when they are.

// shop is a parent that pays through a child, which refunds its own charge when
// the label fails, and ships.
func (s *suite) shop() workflow.Flow[string, string] {
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		var g saga
		out, err := do(ctx, "charge", s.keyed("charge"), in)
		if err != nil {
			return "", err
		}
		g.did(ctx, "refund", s.keyed("refund"), in)
		if _, err := do(ctx, "label", s.keyed("label"), in); err != nil {
			return "", g.back(ctx, err)
		}
		return out, nil
	})
	return workflow.Define("shop", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := do(ctx, "stock", s.keyed("stock"), in); err != nil {
			return "", err
		}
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
}

// The child refunded its charge, the customer paid by phone, and the operator
// says that the charge stands. Before a worker took the run up he resets it
// once more, from an earlier call. That reset forgets the answer, its plan says
// nothing, and the name is refused: the child charges a second time.
func TestKeptAnswerOutlivesASecondReset(t *testing.T) {
	onMemory(t, func(s *suite) {
		fl := s.shop()
		s.world.failNext("label", errBoom)
		stops(s, fl, "o", "7", workflow.StatusFailed)
		s.mustReset("o", journal.ResetRequest{From: "pay#0", KeepCompensated: []string{"pay#0/charge#0"}})
		if err := s.reset("o", journal.ResetRequest{From: "stock#0"}); err != nil {
			return // refused aloud: nobody pays twice
		}
		done(s, fl, "o", "7")
		s.equal("charges", s.keys("charge 7"), "1 effects, one key")
	})
}

// The first refund lost its reply, so the operator had it made again under
// another key, and that one is done. The customer pays by phone, and the
// operator keeps the charge. The next refund is another request, although
// nobody knows about the first one.
func TestKeptChargeWithAnUnknownRefundToo(t *testing.T) {
	onMemory(t, func(s *suite) {
		s.world.failNext("refund", errBoom)
		fails := func() {
			s.world.failNext("courier", errBoom)
			stops(s, s.order(), "o", "7", workflow.StatusFailed)
		}
		fails()
		s.mustReset("o", journal.ResetRequest{From: "refund#0", NextKey: []string{"refund#0"}})
		stops(s, s.order(), "o", "7", workflow.StatusFailed)
		s.equal("refunds", s.world.count("refund 7"), 1)
		s.mustReset("o", journal.ResetRequest{From: "courier#0", KeepCompensated: []string{"charge#0"}})
		fails()
		s.equal("refunds", s.world.count("refund 7"), 2)
	})
}

// The child gave back card A and paid with card B; the parent refunded B, so its
// reset makes a new child. The run is given back after it saved that call and
// before it started the new child, since a service it needs is down. The next plan takes the old child for the one that
// starts again: it accepts that card A stands, and the new child charges it once
// more.
func TestKeptAnswerAboutAReplacedChild(t *testing.T) {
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
		stops(s, order, "o", "7", workflow.StatusFailed)
		s.mustReset("o", journal.ResetRequest{From: "pay#0"})
		if _, err := workflow.RunInline(context.Background(), order, "7", workflow.Store(childless{s.store}), workflow.RunIDOf("o"), workflow.Clock(s.clock)); !errors.Is(err, errKeyService) {
			s.Fatalf("the run was not given back: %v", err)
		}
		if n := len(s.view("o").Children); n != 0 || s.record("o", "pay#0").Finished() {
			s.Fatalf("pay#0 is not saved without a child: %d children", n)
		}
		if err := s.reset("o", journal.ResetRequest{From: "pay#0", KeepCompensated: []string{"pay#0/charge#0"}}); err != nil {
			return // refused: the child that holds this charge never starts again
		}
		done(s, order, "o", "7")
		s.equal("charges of card A", s.keys("charge A"), "1 effects, one key")
	})
}

// childless is a store that starts no child: an outage that passes.
type childless struct{ journal.InlineStore }

func (c childless) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	if req.Parent != nil {
		return journal.Begun{}, errKeyService
	}
	return c.InlineStore.Begin(ctx, req)
}
