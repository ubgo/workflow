package undo_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// serviceAway is the error of a key service that does not answer at this moment.
type serviceAway struct{}

func (serviceAway) Error() string   { return "the key service is away" }
func (serviceAway) Temporary() bool { return true }

// askingCodec is a codec that asks open before it opens a payload of the order.
type askingCodec struct {
	sealed
	open *func() error
}

func (c askingCodec) Unmarshal(ctx context.Context, info journal.CodecInfo, b []byte, v any) error {
	if info.Run == "order-1" && *c.open != nil {
		if err := (*c.open)(); err != nil {
			return err
		}
	}
	return json.Unmarshal(b, v)
}

// paidOrder is an order that charged and sent a mail, in a store whose codec asks open.
func paidOrder(t *testing.T, charge, mail act, open *func() error) journal.InlineStore {
	t.Helper()
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "mail", mail, in)
	})
	store := journal.WithCodec(newStore(), askingCodec{open: open})
	if _, err := workflow.RunInline(context.Background(), fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err != nil {
		t.Fatal(err)
	}
	return store
}

// While the key service of a codec does not answer, nobody is told to give money back by hand:
// who did it would pay twice once the service is there and undo runs again.
func TestAPayloadThatCannotBeOpenedNowIsNoWorkForAPerson(t *testing.T) {
	ended, end := context.WithCancel(context.Background())
	end()
	for name, c := range map[string]struct {
		ctx  context.Context
		why  error
		says error // what the error still matches
	}{
		"the service is away":               {context.Background(), serviceAway{}, serviceAway{}},
		"the service is away, marked final": {context.Background(), workflow.Permanent(serviceAway{}), serviceAway{}},
		"the service answers too late":      {context.Background(), context.DeadlineExceeded, context.DeadlineExceeded},
		"the caller went away":              {ended, context.Canceled, context.Canceled},
	} {
		t.Run(name, func(t *testing.T) {
			b, open := &book{}, (func() error)(nil)
			charge, mail := act{name: "charge", keyed: true, book: b}, act{name: "mail", book: b}
			store := paidOrder(t, charge, mail, &open)

			open = func() error { return c.why }
			plan, planErr := undo.Plan(c.ctx, store, "order-1", actions(t, charge, mail))
			if len(plan.NotCovered) != 0 {
				t.Errorf("the plan names as not covered: %v", plan.NotCovered)
			}
			_, runErr := undo.Run(c.ctx, store, "order-1", actions(t, charge, mail))
			for what, err := range map[string]error{"Plan": planErr, "Run": runErr} {
				if err == nil || errors.Is(err, undo.ErrNotCovered) || !errors.Is(err, c.says) || workflow.IsPermanent(err) {
					t.Errorf("%s: %v, want an error that is no ErrNotCovered, not permanent, and still %v", what, err, c.says)
				}
			}
			if got := b.list(); len(got) != 0 {
				t.Fatalf("it gave back %v", got)
			}

			open = nil
			if res, err := undo.Run(context.Background(), store, "order-1", actions(t, charge, mail)); err != nil || len(res.Undone) != 2 {
				t.Errorf("with the service back: %v, %v", res.Undone, err)
			}
		})
	}
}

// A key that this host does not hold may be on another one, or gone for good: nobody here knows.
// The refusal says both, a program finds the key in it, and Skip is the way out of the second.
func TestAKeyThatThisHostLacksIsNamedInTheRefusal(t *testing.T) {
	ctx := context.Background()
	b, open := &book{}, (func() error)(nil)
	charge, mail := act{name: "charge", keyed: true, book: b}, act{name: "mail", book: b}
	store := paidOrder(t, charge, mail, &open)

	open = func() error { return &journal.MissingKeyError{Need: journal.NeedSeal("k1")} }
	plan, err := undo.Plan(ctx, store, "order-1", actions(t, charge, mail))
	var missing *journal.MissingKeyError
	if !errors.Is(err, undo.ErrNotCovered) || !errors.As(err, &missing) || missing.Need != "seal:k1" || len(plan.NotCovered) != 2 {
		t.Fatalf("a key that is not here: %v, with %v", err, plan.NotCovered)
	}
	if why := plan.NotCovered[0].Why; !strings.Contains(why, "call undo where that key is held") {
		t.Errorf("the reason does not say that another host may do it: %s", why)
	}
	if _, err := undo.Run(ctx, store, "order-1", actions(t, charge, mail), undo.Skip("charge#0", "mail#0")); err != nil {
		t.Errorf("with Skip for a key that is gone for good: %v", err)
	}

	_, err = undo.Run(ctx, journal.WithCodec(store, nil), "order-1", actions(t, charge, mail))
	if missing = nil; !errors.Is(err, undo.ErrNotCovered) || !errors.As(err, &missing) || missing.Need != "codec:sealed" {
		t.Errorf("a store without the codec: %v", err)
	}
	if got := b.list(); len(got) != 0 {
		t.Errorf("it gave back %v", got)
	}
}

// A refund went out and its answer was lost. The next Run sends the same key again, whatever the
// key service does after the plan: a codec that fails then is no "no" of the provider, after
// which the refund would go out under a new key and the money back twice.
func TestAKeyServiceThatGoesAwayAfterThePlanChangesNoKey(t *testing.T) {
	ctx := context.Background()
	b, open := &book{}, (func() error)(nil)
	var keys []string
	answer := errors.New("no answer")
	charge := act{name: "charge", keyed: true, book: b, keys: &keys, undoFail: func() error { return answer }}
	mail := act{name: "mail", book: b}
	store := paidOrder(t, charge, mail, &open)
	if _, err := undo.Run(ctx, store, "order-1", actions(t, charge, mail)); err == nil || len(keys) != 1 {
		t.Fatalf("the setting: %v, keys %v", err, keys)
	}

	answer = nil
	opens := 0
	open = func() error { // the plan opens two payloads of each of the two calls
		if opens++; opens > 4 {
			return serviceAway{}
		}
		return nil
	}
	_, err := undo.Run(ctx, store, "order-1", actions(t, charge, mail))
	if err != nil {
		t.Errorf("the plan had opened every payload: %v", err)
	}
	open = nil
	if _, err := undo.Run(ctx, store, "order-1", actions(t, charge, mail)); err != nil {
		t.Errorf("the last one: %v", err)
	}
	if slices.Sort(keys); len(slices.Compact(keys)) != 1 || len(b.list()) != 2 {
		t.Errorf("the refund went out under the keys %v, and %v was given back", keys, b.list())
	}
}
