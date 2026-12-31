// Command flows-and-calls is the code of the guide docs/concepts/flows-and-calls.md:
// a job, a flow with saved calls, a process that stops in the middle, and what
// CallKey is for.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/filestore"
)

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// snippet:job
var Welcome = workflow.Define("welcome", func(ctx workflow.Ctx, name string) (string, error) {
	return "Hello " + name + ", your account is ready.", nil
})

// snippet:end

// snippet:flow
type Order struct {
	ID    string `json:"id"`
	Cents int64  `json:"cents"`
}

func Checkout(w io.Writer, bank *Bank, courier *Courier) workflow.Flow[Order, string] {
	return workflow.Define("checkout", func(ctx workflow.Ctx, o Order) (string, error) {
		fmt.Fprintln(w, "the function starts at the top")

		charge, err := workflow.Do(ctx, "charge", Charge{bank}, o)
		if err != nil {
			return "", err
		}
		day, err := workflow.Run(ctx, "day", func(ctx context.Context) (string, error) {
			return courier.NextDay(ctx)
		}, workflow.ReadOnly())
		if err != nil {
			return "", err
		}
		label, err := workflow.Do(ctx, "label", Book{courier}, Parcel{Order: o.ID, Day: day})
		if err != nil {
			return "", err
		}
		return charge + ", " + label, nil
	})
}

// snippet:end

// snippet:action
type Charge struct{ bank *Bank }

func (Charge) Name() string { return "payments.charge" }

func (c Charge) Run(ctx context.Context, o Order) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("payments.charge: called outside a flow, so there is no key")
	}
	return c.bank.Charge(ctx, key, o.Cents)
}

func (Charge) Keyed() bool { return true }

// snippet:end

// Parcel is what the courier is asked to fetch, and when.
type Parcel struct {
	Order string `json:"order"`
	Day   string `json:"day"`
}

// Book books the courier.
type Book struct{ courier *Courier }

// Name implements workflow.Action.
func (Book) Name() string { return "courier.book" }

// Keyed implements workflow.Keyed.
func (Book) Keyed() bool { return true }

// Run implements workflow.Action.
func (b Book) Run(ctx context.Context, p Parcel) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("courier.book: called outside a flow, so there is no key")
	}
	return b.courier.Book(ctx, key, p)
}

// snippet:optional
// Rate only reads, so a rehearsal runs it for real.
type Rate struct{}

func (Rate) Name() string                                         { return "rates.read" }
func (Rate) Run(ctx context.Context, cur string) (float64, error) { return 1.25, nil }
func (Rate) ReadOnly() bool                                       { return true }

// Mail can rehearse itself.
type Mail struct{ w io.Writer }

func (Mail) Name() string    { return "mail.send" }
func (Mail) Keyed() bool     { return true }
func (Mail) CanDryRun() bool { return true }
func (m Mail) Run(ctx context.Context, to string) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("mail.send: called outside a flow, so there is no key")
	}
	fmt.Fprintln(m.w, "mail sent to", to, "with key", key)
	return "sent", nil
}
func (m Mail) DryRun(ctx context.Context, to string) (string, error) {
	fmt.Fprintln(m.w, "would mail", to)
	return "not sent", nil
}

// snippet:end

// Careless is Charge without the key, to show what goes wrong. Do not copy it.
type Careless struct{ bank *Bank }

func (Careless) Name() string { return "payments.careless" }

func (c Careless) Run(ctx context.Context, o Order) (string, error) {
	return c.bank.Charge(ctx, "", o.Cents)
}

// Bank is the payment provider: it gives a key it has seen its first answer.
type Bank struct {
	made  int
	byKey map[string]string
	lose  func() // called once, after a charge was made: its answer is lost
}

// Charge takes the money, once per key.
func (b *Bank) Charge(ctx context.Context, key string, cents int64) (string, error) {
	id, seen := b.byKey[key]
	if !seen {
		b.made++
		id = fmt.Sprintf("ch_%d", b.made)
		if key != "" {
			b.byKey[key] = id
		}
	}
	if lose := b.lose; lose != nil {
		b.lose = nil
		lose()
		return "", ctx.Err()
	}
	return id, nil
}

// Courier books parcels.
type Courier struct {
	stop func() // called once, in place of a booking
}

// NextDay is the next day with a free van.
func (c *Courier) NextDay(context.Context) (string, error) { return "monday", nil }

// Book returns the parcel's label. A real one remembers the key, and books a
// parcel once.
func (c *Courier) Book(ctx context.Context, _ string, p Parcel) (string, error) {
	if stop := c.stop; stop != nil {
		c.stop = nil
		stop()
		return "", ctx.Err()
	}
	return "label for " + p.Order + " on " + p.Day, nil
}

func run(ctx context.Context, w io.Writer) error {
	// snippet:run-job
	msg, err := workflow.RunInline(ctx, Welcome, "alice")
	if err != nil {
		return err
	}
	fmt.Fprintln(w, msg)
	// snippet:end

	dir, err := os.MkdirTemp("", "flows-and-calls")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	for _, part := range []func(context.Context, io.Writer, string) error{stopped, lostAnswer, rehearsal, late, watched} {
		if err := part(ctx, w, dir); err != nil {
			return err
		}
	}
	return nil
}

// stopped runs a checkout whose process stops at the courier, twice.
func stopped(ctx context.Context, w io.Writer, dir string) error {
	first, stop := context.WithCancel(ctx)
	defer stop()
	bank, courier := &Bank{byKey: map[string]string{}}, &Courier{stop: stop}

	// snippet:twice
	order := Order{ID: "o-17", Cents: 4000}
	flow := Checkout(w, bank, courier)
	saved := workflow.Observe(func(o workflow.Observed) {
		if o.Record.Key != "" {
			fmt.Fprintln(w, "  saved", o.Record.Key, o.Record.Status)
		}
	})

	// The process is stopped while it talks to the courier.
	_, err := workflow.RunInline(first, flow, order, workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("order-17"), saved)
	fmt.Fprintln(w, "stopped:", err)

	// The next process names the same run and goes on.
	out, err := workflow.RunInline(ctx, flow, order, workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("order-17"), saved)
	fmt.Fprintln(w, "done:", out, err)
	fmt.Fprintln(w, "charges made:", bank.made)
	// snippet:end
	return nil
}

// lostAnswer stops the process after the provider charged and before its
// answer was saved, with the key and without it.
func lostAnswer(ctx context.Context, w io.Writer, dir string) error {
	charge := func(name string, action func(*Bank) workflow.Action[Order, string]) error {
		first, stop := context.WithCancel(ctx)
		defer stop()
		bank := &Bank{byKey: map[string]string{}, lose: stop}
		flow := workflow.Define(name, func(ctx workflow.Ctx, o Order) (string, error) {
			return workflow.Do(ctx, "charge", action(bank), o)
		})
		for _, c := range []context.Context{first, ctx} {
			_, err := workflow.RunInline(c, flow, Order{ID: "o-18", Cents: 4000}, workflow.Store(filestore.Dir(dir)), workflow.RunIDOf(workflow.RunID(name)))
			if err != nil && !errors.Is(err, context.Canceled) {
				return err
			}
		}
		fmt.Fprintf(w, "%s: alice was charged %d time(s)\n", name, bank.made)
		return nil
	}
	if err := charge("with-key", func(b *Bank) workflow.Action[Order, string] { return Charge{b} }); err != nil {
		return err
	}
	return charge("without-key", func(b *Bank) workflow.Action[Order, string] { return Careless{b} })
}

// rehearsal is a dry run.
func rehearsal(ctx context.Context, w io.Writer, _ string) error {
	flow := workflow.Define("notify", func(ctx workflow.Ctx, to string) (string, error) {
		if _, err := workflow.Do(ctx, "rate", Rate{}, "EUR"); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "mail", Mail{w}, to)
	})
	out, err := workflow.RunInline(ctx, flow, "alice@example.com", workflow.DryRun())
	fmt.Fprintln(w, "rehearsal:", out, err)
	return nil
}

// Slow ignores its context.
type Slow struct {
	answer chan string // what it waits for
	ended  chan string
}

// Name implements workflow.Action.
func (Slow) Name() string { return "report.build" }

// Run implements workflow.Action.
func (s Slow) Run(_ context.Context, _ string) (string, error) {
	got := <-s.answer
	s.ended <- "the first try ended later, with " + got
	return got, nil
}

// late shows an action that goes on after its Timeout.
func late(ctx context.Context, w io.Writer, _ string) error {
	slow := Slow{answer: make(chan string), ended: make(chan string, 1)}
	flow := workflow.Define("report", func(ctx workflow.Ctx, month string) (string, error) {
		// snippet:timeout
		return workflow.Do(ctx, "report", slow, month, workflow.Timeout(20*time.Millisecond))
		// snippet:end
	})
	_, err := workflow.RunInline(ctx, flow, "may")
	fmt.Fprintln(w, "error:", err)
	fmt.Fprintln(w, "is ErrTimeout:", errors.Is(err, workflow.ErrTimeout))
	slow.answer <- "a report nobody reads"
	fmt.Fprintln(w, <-slow.ended)
	return nil
}

// watched runs a flow with a hook.
func watched(ctx context.Context, w io.Writer, _ string) error {
	// snippet:hooks
	timing := workflow.Hook(workflow.Hooks{
		Before: func(ctx context.Context, c workflow.CallInfo) context.Context {
			fmt.Fprintln(w, "try starts:", c.Key, c.Action)
			return ctx
		},
		After: func(ctx context.Context, c workflow.CallInfo, r workflow.CallResult) {
			fmt.Fprintln(w, "try ended:", c.Key, "error:", r.Err)
		},
	})
	// snippet:end
	bank := &Bank{byKey: map[string]string{}}
	_, err := workflow.RunInline(ctx, Checkout(io.Discard, bank, &Courier{}), Order{ID: "o-19", Cents: 900}, timing)
	return err
}
