package undo_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// closedVault is a codec that seals no input of the call at while closed is set.
type closedVault struct {
	sealed
	closed *error
	at     string
}

func (c closedVault) Marshal(ctx context.Context, info journal.CodecInfo, v any) ([]byte, error) {
	if *c.closed != nil && info.Payload == journal.PayloadInput && info.Key == c.at {
		return nil, *c.closed
	}
	return c.sealed.Marshal(ctx, info, v)
}

// An order paid, and is reset from the payment. This time the codec cannot seal the input,
// so nothing is sent, and what the attempt before paid stands. The flow must not hear a
// plain "permanent", which means that nothing happened. It gives the money back, and undo
// then never gives it back once more: it asks a person, since nobody knows whether the
// call that was never sent was the same payment.
func TestAnInputThatCannotBeSealedLeavesTheOlderPayment(t *testing.T) {
	down := errors.New("the vault is closed")
	for _, how := range []string{"Do", "Do without a key", "Call"} {
		for name, cause := range map[string]error{"an outage": down, "for good": workflow.Permanent(down)} {
			t.Run(how+"/"+name, func(t *testing.T) {
				ctx, b := context.Background(), &book{}
				var closed, heard error
				charges, refunds := 0, 0
				charge := act{name: "charge", keyed: how != "Do without a key", book: b, runs: &charges}
				refund := act{name: "refund", keyed: true, runs: &refunds}
				card := workflow.Define("card", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "charge", charge, in) })
				fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
					var err error
					if how == "Call" {
						_, err = workflow.Call(ctx, "pay", card, in)
					} else {
						_, err = workflow.Do(ctx, "pay", charge, in)
					}
					heard = err
					if err == nil {
						return "", workflow.Permanent(errors.New("no courier"))
					}
					if workflow.IsPermanent(err) { // nothing was done
						return "", err
					}
					paid, _ := workflow.LastCall(ctx)
					_, rerr := workflow.Do(workflow.Compensating(ctx, paid), "refund", refund, in)
					return "", errors.Join(err, rerr)
				})
				store := journal.WithCodec(newStore(), closedVault{closed: &closed, at: "pay#0"})
				run := func(more ...workflow.InlineOption) error {
					_, err := workflow.RunInline(ctx, fl, "o1", append(more, workflow.Store(store), workflow.RunIDOf("order-1"))...)
					return err
				}
				if err := run(); err == nil || charges != 1 {
					t.Fatalf("setting: %v, %d charges", err, charges)
				}
				closed = cause
				_ = run(workflow.ResetFrom("pay#0"))
				if heard == nil || charges != 1 {
					t.Fatalf("setting: the flow heard %v, %d charges", heard, charges)
				}
				if workflow.IsPermanent(heard) || cause != down && !strings.Contains(heard.Error(), "an earlier attempt did it") {
					t.Errorf("the flow hears %q, permanent %v, and the payment of the attempt before stands", heard, workflow.IsPermanent(heard))
				}
				if refunds != 1 {
					t.Errorf("the flow gave back %d times", refunds)
				}
				closed = nil
				_, err := undo.Run(ctx, store, "order-1", actions(t, charge))
				if len(b.list()) != 0 || !errors.Is(err, undo.ErrNotCovered) {
					t.Errorf("undo gave back %v once more (%v), want it to ask a person", b.list(), err)
				}
			})
		}
	}
}
