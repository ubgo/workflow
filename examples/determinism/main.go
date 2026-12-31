// Command determinism is the code of the guide docs/concepts/determinism.md: a
// flow that decides on the clock and stops as changed, the same flow with the
// time read in a saved call, and how a saved call is found again.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// Parcel is one parcel to send.
type Parcel struct {
	ID string `json:"id"`
}

// Send books a carrier for a parcel.
type Send struct {
	w       io.Writer
	carrier string
}

// Name implements workflow.Action.
func (s Send) Name() string { return "send." + s.carrier }

// Keyed implements workflow.Keyed.
func (Send) Keyed() bool { return true }

// Run implements workflow.Action.
func (s Send) Run(ctx context.Context, p Parcel) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New(s.Name() + ": called outside a flow, so there is no key")
	}
	_, key, _ = strings.Cut(key, "/") // without the run's own part, which is random
	fmt.Fprintf(s.w, "  %s booked for %s, key %s\n", s.carrier, p.ID, key)
	return s.carrier + " " + p.ID, nil
}

// wrong decides on the clock, which gives another answer on the next pass.
func wrong(clk clock.Clock, bike, van Send) workflow.Flow[Parcel, string] {
	// snippet:wrong
	return workflow.Define("ship.wrong", func(ctx workflow.Ctx, p Parcel) (string, error) {
		id, carrier := "van", van
		if clk.Now().Hour() < 18 { // wrong: another answer on the next pass
			id, carrier = "bike", bike
		}
		label, err := workflow.Do(ctx, id, carrier, p)
		if err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, "pickup", time.Hour); err != nil {
			return "", err
		}
		return label, nil
	})
	// snippet:end
}

// right reads the clock in a Run, whose result is saved.
func right(clk clock.Clock, bike, van Send) workflow.Flow[Parcel, string] {
	// snippet:right
	return workflow.Define("ship", func(ctx workflow.Ctx, p Parcel) (string, error) {
		hour, err := workflow.Run(ctx, "hour", func(context.Context) (int, error) {
			return clk.Now().Hour(), nil
		}, workflow.ReadOnly())
		if err != nil {
			return "", err
		}
		id, carrier := "van", van
		if hour < 18 {
			id, carrier = "bike", bike
		}
		label, err := workflow.Do(ctx, id, carrier, p)
		if err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, "pickup", time.Hour); err != nil {
			return "", err
		}
		return label, nil
	})
	// snippet:end
}

// Batch is the parcels of one shop.
type Batch struct {
	Shop    string   `json:"shop"`
	Parcels []Parcel `json:"parcels"`
}

// each books one carrier per parcel, one after another.
func each(van Send) workflow.Flow[Batch, int] {
	return workflow.Define("ship.each", func(ctx workflow.Ctx, b Batch) (int, error) {
		// snippet:loop
		for _, p := range b.Parcels {
			if _, err := workflow.Do(ctx, "van", van, p); err != nil {
				return 0, err
			}
		}
		// snippet:end
		return len(b.Parcels), nil
	})
}

// both runs two calls beside each other.
func both(bike, van Send) workflow.Flow[Parcel, string] {
	return workflow.Define("ship.both", func(ctx workflow.Ctx, p Parcel) (string, error) {
		// snippet:go
		label := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { // its own ctx
			return workflow.Do(ctx, "van", van, p)
		})
		weight := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
			return workflow.Run(ctx, "weight", func(context.Context) (string, error) { return "2 kg", nil }) // ask the scales
		})
		a, err := label.Get(ctx)
		if err != nil {
			return "", err
		}
		b, err := weight.Get(ctx)
		if err != nil {
			return "", err
		}
		// snippet:end
		return a + ", " + b, nil
	})
}

// deferred shows what a defer does when the run pauses.
func deferred(w io.Writer) workflow.Flow[Parcel, string] {
	return workflow.Define("ship.deferred", func(ctx workflow.Ctx, p Parcel) (out string, err error) {
		// snippet:defer
		defer fmt.Fprintln(w, "  plain defer")
		defer func() {
			_, _ = workflow.Run(ctx, "closed", func(context.Context) (bool, error) {
				fmt.Fprintln(w, "  saved call in a defer")
				return true, nil
			})
		}()
		if err := workflow.Sleep(ctx, "pickup", time.Hour); err != nil {
			return "", err
		}
		// snippet:end
		return p.ID, nil
	})
}

func run(ctx context.Context, w io.Writer) error {
	bike, van := Send{w, "bike"}, Send{w, "van"}
	// The clock of the examples: 17:30, and it jumps over every sleep.
	evening := func() *clock.Fake { return clock.NewFake(time.Date(2026, 5, 4, 17, 30, 0, 0, time.UTC)) }

	fmt.Fprintln(w, "decide on the clock:")
	clk := evening()
	_, err := workflow.RunInline(ctx, wrong(clk, bike, van), Parcel{ID: "p-1"}, workflow.Clock(clk))
	fmt.Fprintln(w, " ", err)
	fmt.Fprintln(w, "  is ErrChanged:", errors.Is(err, workflow.ErrChanged))

	fmt.Fprintln(w, "decide on a saved call:")
	clk = evening()
	label, err := workflow.RunInline(ctx, right(clk, bike, van), Parcel{ID: "p-1"}, workflow.Clock(clk))
	fmt.Fprintln(w, " ", label, err)

	fmt.Fprintln(w, "one id in a loop:")
	saved := workflow.Observe(func(o workflow.Observed) {
		if o.Record.Status == journal.StatusDone {
			fmt.Fprintln(w, "  saved at", o.Record.Key)
		}
	})
	parcels := []Parcel{{ID: "p-1"}, {ID: "p-2"}, {ID: "p-2"}}
	if _, err := workflow.RunInline(ctx, each(van), Batch{Shop: "acme", Parcels: parcels}, saved); err != nil {
		return err
	}

	fmt.Fprintln(w, "two branches:")
	out, err := workflow.RunInline(ctx, both(bike, van), Parcel{ID: "p-3"})
	fmt.Fprintln(w, " ", out, err)

	fmt.Fprintln(w, "defers and a pause:")
	out, err = workflow.RunInline(ctx, deferred(w), Parcel{ID: "p-4"}, workflow.Clock(evening()))
	fmt.Fprintln(w, "  done:", out, err)
	return nil
}
