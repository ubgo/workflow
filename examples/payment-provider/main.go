// Command payment-provider charges a card and gives the money back, against a
// provider that loses replies, fails, declines and forgets. It is the code of
// docs/guides/payment-provider.md.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/filestore"
)

// Order is what Alice bought.
type Order struct {
	ID    string `json:"id"`
	Card  string `json:"card"`
	Cents int64  `json:"cents"`
}

// Courier books a parcel. down is its answer when it has no driver.
type Courier struct{ down error }

// Name implements workflow.Action.
func (*Courier) Name() string { return "courier.book" }

// Keyed implements workflow.Keyed.
func (*Courier) Keyed() bool { return true }

// Run implements workflow.Action.
func (c *Courier) Run(ctx context.Context, order string) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("courier.book: called outside a flow, so there is no key")
	}
	return c.request(key, order)
}

// request stands for the request to the courier, which books once for each key.
func (c *Courier) request(_, order string) (string, error) { return "label for " + order, c.down }

// Pay takes the money for one order.
func Pay(charge workflow.Action[ChargeInput, string], opts ...workflow.CallOption) workflow.Flow[Order, string] {
	return workflow.Define("order.pay", func(ctx workflow.Ctx, o Order) (string, error) {
		return workflow.Do(ctx, "charge", charge, ChargeInput{Order: o.ID, Card: o.Card, Cents: o.Cents}, opts...)
	})
}

// snippet:policy
var policy = workflow.RetryPolicy{Attempts: 6, Initial: 2 * time.Second, Max: time.Minute, Until: time.Hour}

// snippet:end

// snippet:flow
// Sell takes the money and books the courier, or gives the money back.
func Sell(p *provider, courier *Courier) workflow.Flow[Order, string] {
	return workflow.Define("order.sell", func(ctx workflow.Ctx, o Order) (string, error) {
		id, err := workflow.Do(ctx, "charge", LateCharge{Charge{p: p}},
			ChargeInput{Order: o.ID, Card: o.Card, Cents: o.Cents}, workflow.Retry(policy))
		if err != nil {
			return "", err
		}
		paid, _ := workflow.LastCall(ctx)

		label, err := workflow.Do(ctx, "courier", courier, o.ID)
		if err != nil && !workflow.IsPermanent(err) {
			return "", err // nobody knows: the parcel may be on its way
		}
		if err != nil {
			_, undo := workflow.Do(workflow.Compensating(ctx, paid), "refund", Refund{p},
				RefundInput{Order: o.ID, Charge: id, Cents: o.Cents}, workflow.Retry(policy))
			return "", errors.Join(err, undo)
		}
		return label, nil
	})
}

// snippet:end

// desk runs the flows of one story: one provider, one clock, one folder.
type desk struct {
	ctx context.Context
	w   io.Writer
	clk *clock.Fake
	p   *provider
	dir string
}

func open(ctx context.Context, w io.Writer, dir string) *desk {
	clk := clock.NewFake(time.Date(2026, 3, 6, 9, 0, 0, 0, time.UTC))
	return &desk{ctx: ctx, w: w, clk: clk, p: &provider{w: w, clk: clk, saved: map[string]answer{}}, dir: dir}
}

var alice = Order{ID: "o-17", Card: "card_alice", Cents: 4000}

// run runs, or goes on with, Alice's order; an id in opts names another run.
func (d *desk) run(what string, fl workflow.Flow[Order, string], opts ...workflow.InlineOption) (string, error) {
	fmt.Fprintln(d.w, what)
	opts = append([]workflow.InlineOption{workflow.Store(filestore.Dir(d.dir)), workflow.RunIDOf("order-17"), workflow.Clock(d.clk)}, opts...)
	out, err := workflow.RunInline(d.ctx, fl, alice, opts...)
	line := out
	if err != nil {
		line = strings.ReplaceAll(err.Error(), "\n", ", and ")
	}
	fmt.Fprintln(d.w, "  =>", line)
	return out, err
}

func (d *desk) total() {
	fmt.Fprintf(d.w, "paid %d time(s), given back %d time(s)\n", d.p.taken(), len(d.p.refunds))
}

// noDriver is a clear no: the courier booked nothing.
var noDriver = workflow.Permanent(errors.New("no driver today"))

func stories() []func(*desk) {
	return []func(*desk){
		func(d *desk) {
			d.p.faults = []fault{loseReply}
			_, _ = d.run("the reply is lost", Pay(Charge{p: d.p}))
			_, _ = d.run("reset from the charge", Pay(Charge{p: d.p}), workflow.ResetFrom("charge#0"))
			d.total()
		},
		func(d *desk) {
			d.p.faults = []fault{failBefore}
			_, _ = d.run("the provider breaks before the work", Pay(Charge{p: d.p}, workflow.Retry(policy)))
			_, _ = d.run("reset from the charge", Pay(Charge{p: d.p}), workflow.ResetFrom("charge#0"))
			d.total()
		},
		func(d *desk) {
			d.p.faults = []fault{loseReply}
			_, _ = d.run("friday, the reply is lost", Pay(Charge{p: d.p}))
			d.clk.Advance(72 * time.Hour)
			_, _ = d.run("monday, reset from the charge", Pay(Charge{p: d.p}), workflow.ResetFrom("charge#0"))
			d.total()
		},
		func(d *desk) {
			d.p.faults = []fault{loseReply}
			_, _ = d.run("friday, the reply is lost", Pay(LateCharge{Charge{p: d.p}}))
			d.clk.Advance(72 * time.Hour)
			_, _ = d.run("monday, reset from the charge", Pay(LateCharge{Charge{p: d.p}}), workflow.ResetFrom("charge#0"))
			d.total()
		},
		func(d *desk) {
			d.p.faults = []fault{fine, loseReply}
			_, _ = d.run("no courier, and the reply to the refund is lost", Sell(d.p, &Courier{noDriver}))
			d.total()
		},
		func(d *desk) {
			d.p.faults = []fault{fine, loseReply, loseReply, loseReply, loseReply, loseReply, loseReply}
			sell := Sell(d.p, &Courier{noDriver})
			_, _ = d.run("no reply to any try of the refund", sell)
			_, _ = d.run("reset from the refund", sell, workflow.ResetFrom("refund#0"))
			d.total()
		},
		func(d *desk) {
			d.p.closed = true
			sell := Sell(d.p, &Courier{noDriver})
			_, _ = d.run("the provider refuses the refund", sell)
			d.p.closed = false
			_, _ = d.run("reset from the refund", sell, workflow.ResetFrom("refund#0"))
			d.total()
		},
	}
}

func run(ctx context.Context, w io.Writer) error {
	for _, story := range stories() {
		dir, err := os.MkdirTemp("", "payment")
		if err != nil {
			return err
		}
		story(open(ctx, w, dir))
		if err := os.RemoveAll(dir); err != nil {
			return err
		}
	}
	return nil
}

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
}
