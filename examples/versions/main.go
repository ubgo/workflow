// Command versions changes the code of a flow while a run of it waits. It is
// the code of docs/concepts/versions.md.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/filestore"
)

// Order is what a customer bought.
type Order struct {
	ID    string `json:"id"`
	Cents int64  `json:"cents"`
}

// Packed says that the order is in its box.
var Packed = workflow.NewSignal[string]("packed")

// shop does what the flows ask and says so.
type shop struct {
	w    io.Writer
	name string
}

func (s shop) Name() string { return s.name }
func (s shop) Keyed() bool  { return true }
func (s shop) Run(ctx context.Context, o Order) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New(s.name + ": called outside a flow, so there is no key")
	}
	return s.request(key, o)
}

// request stands for a request to a provider, which does the work of a key once.
func (s shop) request(_ string, o Order) (string, error) {
	fmt.Fprintf(s.w, "  %s %s\n", s.name, o.ID)
	return s.name + "-" + o.ID, nil
}

// snippet:v1
// checkoutV1 charges, waits until the order is packed, and ships it.
func checkoutV1(charge, ship workflow.Action[Order, string]) func(workflow.Ctx, Order) (string, error) {
	return func(ctx workflow.Ctx, o Order) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, o); err != nil {
			return "", err
		}
		if _, err := workflow.Wait(ctx, "packed", Packed); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ship", ship, o)
	}
}

// snippet:end

// snippet:v2
// checkoutV2 also reserves the goods, before it charges.
func checkoutV2(reserve, charge, ship workflow.Action[Order, string]) func(workflow.Ctx, Order) (string, error) {
	return func(ctx workflow.Ctx, o Order) (string, error) {
		if _, err := workflow.Do(ctx, "reserve", reserve, o); err != nil {
			return "", err
		}
		if _, err := workflow.Do(ctx, "charge", charge, o); err != nil {
			return "", err
		}
		if _, err := workflow.Wait(ctx, "packed", Packed); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ship", ship, o)
	}
}

// snippet:end

// snippet:upgrade
// checkoutBoth serves new runs, and the runs of version 1 on their old path.
func checkoutBoth(reserve, charge, ship workflow.Action[Order, string]) workflow.Flow[Order, string] {
	return workflow.Define("checkout", func(ctx workflow.Ctx, o Order) (string, error) {
		if workflow.Info(ctx).Version >= 2 {
			if _, err := workflow.Do(ctx, "reserve", reserve, o); err != nil {
				return "", err
			}
		}
		if _, err := workflow.Do(ctx, "charge", charge, o); err != nil {
			return "", err
		}
		if _, err := workflow.Wait(ctx, "packed", Packed); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ship", ship, o)
	}, workflow.Version(2), workflow.UpgradeFrom(1), workflow.Accepts(Packed))
}

// snippet:end

func runCheckout(ctx context.Context, w io.Writer, dir string) error {
	charge, ship, reserve := shop{w, "charge"}, shop{w, "ship"}, shop{w, "reserve"}
	packed := workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return json.Marshal("box 3") })

	// snippet:define
	v1 := workflow.Define("checkout", checkoutV1(charge, ship), workflow.Accepts(Packed)) // Version(1) when you do not say
	v2 := workflow.Define("checkout", checkoutV2(reserve, charge, ship), workflow.Version(2), workflow.Accepts(Packed))
	// snippet:end
	forgot := workflow.Define("checkout", checkoutV2(reserve, charge, ship), workflow.Accepts(Packed))

	// snippet:story
	bob, store := Order{ID: "bob-1", Cents: 900}, workflow.Store(filestore.Dir(dir))
	try := func(what string, fl workflow.Flow[Order, string], o Order, opts ...workflow.InlineOption) {
		fmt.Fprintln(w, what)
		out, err := workflow.RunInline(ctx, fl, o, append(opts, store, workflow.RunIDOf(workflow.RunID(o.ID)))...)
		if err != nil {
			out = err.Error()
		}
		fmt.Fprintln(w, "  =>", out)
	}
	try("monday, version 1", v1, bob)
	try("tuesday, the new code with the old number", forgot, bob, packed)
	try("tuesday, the new code as version 2", v2, bob, packed)
	try("wednesday, version 2 with UpgradeFrom(1)", checkoutBoth(reserve, charge, ship), bob, packed)
	try("wednesday, a new order", checkoutBoth(reserve, charge, ship), Order{ID: "maria-2", Cents: 500}, packed)
	// snippet:end
	return nil
}

// snippet:plan
// Plan is the state of version 1: a price in whole euros.
type Plan struct {
	Customer string `json:"customer"`
	Months   int    `json:"months"`
	Euros    int    `json:"euros,omitempty"`
	Cents    int    `json:"cents,omitempty"` // since version 2
}

// billingV2 keeps the price in cents. A run of version 1 finishes its month in
// euros, and comes back with its next generation, which has cents.
func billingV2(charge workflow.Action[Plan, string]) workflow.Flow[Plan, string] {
	self := workflow.Ref[Plan, string]("billing")
	return workflow.Define("billing", func(ctx workflow.Ctx, p Plan) (string, error) {
		if workflow.Info(ctx).PrevPin == 1 {
			p.Cents, p.Euros = p.Euros*100, 0
		}
		return month(ctx, self, charge, p)
	}, workflow.Version(2), workflow.UpgradeFrom(1), workflow.ContinueFrom(1))
}

// snippet:end

// month is one generation of billing, in both versions: a month and a charge.
func month(ctx workflow.Ctx, self workflow.Flow[Plan, string], charge workflow.Action[Plan, string], p Plan) (string, error) {
	if err := workflow.Sleep(ctx, "month", 30*24*time.Hour); err != nil {
		return "", err
	}
	receipt, err := workflow.Do(ctx, "charge", charge, p)
	if err != nil {
		return "", err
	}
	if p.Months--; p.Months <= 0 {
		return receipt, nil
	}
	return "", self.ContinueAsNew(ctx, p)
}

type bill struct{ w io.Writer }

func (bill) Name() string { return "card.charge" }
func (bill) Keyed() bool  { return true }
func (b bill) Run(ctx context.Context, p Plan) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("card.charge: called outside a flow, so there is no key")
	}
	return b.request(key, p)
}

// request stands for the request to the bank, which takes the money of a key once.
func (b bill) request(_ string, p Plan) (string, error) {
	fmt.Fprintf(b.w, "  charge %s: %d euros, %d cents\n", p.Customer, p.Euros, p.Cents)
	return "paid", nil
}

// snippet:decode
// CardV1 is what version 1 of the code saved. Token stands for the card at the provider:
// what a run saves is no place for its number.
type CardV1 struct {
	Token string `json:"token"`
	Limit int    `json:"limit"`
	Bank  string `json:"bank"`
}

// CardV2 is what today's code reads: Limit has a new name, Bank is gone, and
// Country is new.
type CardV2 struct {
	Token   string `json:"token"`
	Max     int    `json:"max"`
	Country string `json:"country"`
}

// CardV3 says that a limit nobody saved must never be read as zero.
type CardV3 struct {
	Token string `json:"token"`
	Max   int    `json:"max" workflow:"required"`
}

// snippet:end

// pay reads the card, waits a night and says what it knows about the card.
func pay[Card any](v Card) workflow.Flow[string, string] {
	return workflow.Define("pay", func(ctx workflow.Ctx, _ string) (string, error) {
		c, err := workflow.Run(ctx, "card", func(context.Context) (Card, error) { return v, nil })
		if err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, "night", 8*time.Hour); err != nil {
			return "", err
		}
		return fmt.Sprintf("%+v", c), nil
	})
}

func runDecode(ctx context.Context, w io.Writer, dir string) error {
	evening := workflow.Clock(clock.NewFake(time.Now().Add(24 * time.Hour)))
	for _, next := range []workflow.Flow[string, string]{pay(CardV2{}), pay(CardV3{})} {
		id := workflow.RunIDOf("alice")
		store := workflow.Store(filestore.Dir(dir))
		if _, err := workflow.RunInline(ctx, pay(CardV1{Token: "tok_7", Limit: 500, Bank: "acme"}), "", store, id); !errors.Is(err, workflow.ErrWaiting) {
			return err
		}
		out, err := workflow.RunInline(ctx, next, "", store, id, evening)
		if err != nil {
			fmt.Fprintln(w, err)
		} else {
			fmt.Fprintln(w, out)
		}
		if err := os.RemoveAll(dir); err != nil {
			return err
		}
	}
	return nil
}

// snippet:refused
// Refused has a tag beside a required field that not every Go version reads
// the same way.
type Refused struct {
	Max   int       `json:"max" workflow:"required"`
	Until time.Time `json:"until,format:DateOnly"`
}

// snippet:end

func run(ctx context.Context, w io.Writer) error {
	dir, err := os.MkdirTemp("", "versions")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	if err := runCheckout(ctx, w, dir+"/checkout"); err != nil {
		return err
	}
	if err := runBilling(ctx, w, dir+"/billing"); err != nil {
		return err
	}
	if err := runDecode(ctx, w, dir+"/cards"); err != nil {
		return err
	}
	_, err = workflow.RunInline(ctx, pay(Refused{}), "")
	fmt.Fprintln(w, err)
	return nil
}

func runBilling(ctx context.Context, w io.Writer, dir string) error {
	self := workflow.Ref[Plan, string]("billing")
	v1 := workflow.Define("billing", func(ctx workflow.Ctx, p Plan) (string, error) { return month(ctx, self, bill{w}, p) })
	opts := []workflow.InlineOption{workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("acme")}
	start := Plan{Customer: "acme", Months: 3, Euros: 20}
	if _, err := workflow.RunInline(ctx, v1, start, opts...); !errors.Is(err, workflow.ErrWaiting) {
		return err
	}
	opts = append(opts, workflow.Clock(clock.NewFake(time.Now().Add(31*24*time.Hour))))
	_, err := workflow.RunInline(ctx, billingV2(bill{w}), start, opts...)
	return err
}

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
}
