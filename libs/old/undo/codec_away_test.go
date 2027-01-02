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
			for _, n := range plan.NotCovered {
				if !strings.Contains(n.Why, "give back nothing by hand for it yet") {
					t.Errorf("the plan sends a person to %s: %s", n.Key, n.Why)
				}
			}
			_, runErr := undo.Run(c.ctx, store, "order-1", actions(t, charge, mail))
			for what, err := range map[string]error{"Plan": planErr, "Run": runErr} {
				if err == nil || errors.Is(err, undo.ErrNotCovered) || !errors.Is(err, c.says) || workflow.IsPermanent(err) {
					t.Errorf("%s: %v, want an error that is no ErrNotCovered, not permanent, and still %v", what, err, c.says)
				}
				if away := c.says == error(serviceAway{}); away && (!errors.Is(err, undo.ErrNotOpened) || !journal.Temporary(err)) {
					t.Errorf("%s: %v, want ErrNotOpened, and that it is temporary", what, err)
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
// So it is no work for a person either, a program finds the key in the error, and for a key that
// is gone for good the names in the error are for Skip, which needs no key.
func TestAKeyThatThisHostLacksIsNamedInTheRefusal(t *testing.T) {
	ctx := context.Background()
	b, open := &book{}, (func() error)(nil)
	charge, mail := act{name: "charge", keyed: true, book: b}, act{name: "mail", book: b}
	store := paidOrder(t, charge, mail, &open)
	lacks := func(what string, err error, need string) *undo.NotOpenedError {
		t.Helper()
		var missing *journal.MissingKeyError
		var closed *undo.NotOpenedError
		if errors.Is(err, undo.ErrNotCovered) || !errors.As(err, &closed) || !errors.Is(err, undo.ErrNotOpened) || !errors.As(err, &missing) || missing.Need != need {
			t.Fatalf("%s: %v, want ErrNotOpened with %s in it", what, err, need)
		}
		if got := b.list(); len(got) != 0 {
			t.Fatalf("%s: it gave back %v", what, got)
		}
		return closed
	}

	_, err := undo.Run(ctx, journal.WithCodec(store, nil), "order-1", actions(t, charge, mail))
	lacks("a store without the codec", err, "codec:sealed")

	lost := ""
	open = func() error {
		if lost == "" {
			return nil
		}
		return &journal.MissingKeyError{Need: journal.NeedSeal(lost)}
	}
	lost = "k1"
	plan, err := undo.Plan(ctx, store, "order-1", actions(t, charge)) // the mail has no undo action
	if closed := lacks("with an effect that is not covered", err, "seal:k1"); !slices.Equal(closed.Keys, []string{"charge#0"}) || len(plan.NotCovered) != 2 {
		t.Errorf("the error names %v, and the plan %v: want the charge alone, and both", closed.Keys, plan.NotCovered)
	}
	_, err = undo.Run(ctx, store, "order-1", actions(t, charge, mail))
	closed := lacks("Run", err, "seal:k1")
	if text := closed.Error(); !strings.Contains(text, "where the key is held") || !strings.Contains(text, "undo.Skip") {
		t.Errorf("the error does not name both ways out: %s", text)
	}
	if _, err := undo.Run(ctx, store, "order-1", actions(t, charge, mail), undo.Skip(closed.Keys...)); err != nil {
		t.Errorf("with Skip for a key that is gone for good: %v", err)
	}
	if res, err := undo.Run(ctx, store, "order-1", actions(t, charge, mail), undo.Skip("mail#0")); err == nil {
		t.Errorf("with Skip for one of the two: %v", res)
	}
}

// Run opens every payload before it gives the first thing back. So a key service that goes away
// after that stops no undo half way.
func TestAKeyServiceThatGoesAwayAfterThePlanStopsNoUndo(t *testing.T) {
	ctx := context.Background()
	b, open := &book{}, (func() error)(nil)
	charge, mail := act{name: "charge", keyed: true, book: b}, act{name: "mail", book: b}
	store := paidOrder(t, charge, mail, &open)
	opens := 0
	open = func() error { // the plan opens two payloads of each of the two calls
		if opens++; opens > 4 {
			return serviceAway{}
		}
		return nil
	}
	if res, err := undo.Run(ctx, store, "order-1", actions(t, charge, mail)); err != nil || len(b.list()) != 2 {
		t.Errorf("the plan had opened every payload: %v, %v", res.Undone, err)
	}
}
