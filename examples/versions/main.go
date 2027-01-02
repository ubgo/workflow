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
	"strings"
	"sync"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/memory"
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

// billingV2 keeps the price in cents. A month that began on version 1 is charged in euros,
// as it began. The next one begins on version 2, and has cents. Each question is needed: the
// version says how this month began, and the euros say that the state is still the old one.
func billingV2(charge workflow.Action[Plan, string]) workflow.Flow[Plan, string] {
	self := workflow.Ref[Plan, string]("billing")
	return workflow.Define("billing", func(ctx workflow.Ctx, p Plan) (string, error) {
		if workflow.Info(ctx).Version >= 2 && p.Euros > 0 {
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

// bill charges a card, and notes what each customer paid.
type bill struct {
	mu   sync.Mutex
	paid map[string][]string
}

func (*bill) Name() string { return "card.charge" }
func (*bill) Keyed() bool  { return true }
func (b *bill) Run(ctx context.Context, p Plan) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("card.charge: called outside a flow, so there is no key")
	}
	return b.request(key, p)
}

// request stands for the request to the bank, which takes the money of a key once.
func (b *bill) request(_ string, p Plan) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	sum := fmt.Sprint(p.Cents, " cents")
	if p.Euros > 0 {
		sum = fmt.Sprint(p.Euros, " euros")
	}
	b.paid[p.Customer] = append(b.paid[p.Customer], sum)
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
	if err := runBilling(ctx, w); err != nil {
		return err
	}
	if err := runCourse(ctx, w); err != nil {
		return err
	}
	if err := runRent(ctx, w); err != nil {
		return err
	}
	if err := runDecode(ctx, w, dir+"/cards"); err != nil {
		return err
	}
	_, err = workflow.RunInline(ctx, pay(Refused{}), "")
	fmt.Fprintln(w, err)
	return nil
}

// runBilling deploys version 2 while three customers are in the middle of a month. Acme is in
// the first month, and Bolt in the second, which version 1 began as well. Cora is in the
// second month too, and an operator moves that run to version 2.
func runBilling(ctx context.Context, w io.Writer) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	bank := &bill{paid: map[string][]string{}}
	self := workflow.Ref[Plan, string]("billing")
	v1 := workflow.Define("billing", func(ctx workflow.Ctx, p Plan) (string, error) { return month(ctx, self, bank, p) })
	clk := clock.NewFake(time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC))
	be := memory.New(memory.WithClock(clk))

	// serve is a process with one version of the flow, until stop.
	serve := func(fl workflow.Flow[Plan, string]) (eng *engine.Engine, stop func() error, err error) {
		eng = engine.New(be, engine.Clock(clk))
		worker := eng.Worker()
		if err := worker.Register(fl); err != nil {
			return nil, nil, err
		}
		ended := make(chan error, 1)
		go func() { ended <- worker.Start(ctx) }()
		return eng, func() error { return errors.Join(worker.Drain(ctx), <-ended) }, eng.Idle(ctx)
	}
	pass := func(eng *engine.Engine) error { // a month goes by
		clk.Advance(30 * 24 * time.Hour)
		return eng.Idle(ctx)
	}

	old, stop, err := serve(v1)
	if err != nil {
		return err
	}
	start := func(customer string, months int) (workflow.RunRef, error) {
		run, err := v1.Start(ctx, old, Plan{Customer: customer, Months: months, Euros: 20})
		if err != nil {
			return workflow.RunRef{}, err
		}
		return run.Ref(), old.Idle(ctx)
	}
	if _, err := start("bolt", 4); err != nil {
		return err
	}
	cora, err := start("cora", 4)
	if err != nil {
		return err
	}
	if err := pass(old); err != nil {
		return err
	}
	if _, err := start("acme", 3); err != nil {
		return err
	}
	if err := stop(); err != nil {
		return err
	}

	eng, stop, err := serve(billingV2(bank))
	if err != nil {
		return err
	}
	if err := eng.Move(ctx, cora, 2); err != nil {
		return err
	}
	for range 3 {
		if err := pass(eng); err != nil {
			return err
		}
	}
	for _, c := range []string{"acme", "bolt", "cora"} {
		fmt.Fprintf(w, "%s: %s\n", c, strings.Join(bank.paid[c], ", "))
	}
	return stop()
}

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
}
