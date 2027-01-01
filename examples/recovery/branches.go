package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
)

// snippet:branches
// giveBack makes every undo in a branch of its own, so none waits for another.
func giveBack(ctx workflow.Ctx, undo []func(workflow.Ctx) error) error {
	var branches []*workflow.Future[bool]
	for _, u := range undo {
		branches = append(branches, workflow.Go(ctx, func(ctx workflow.Ctx) (bool, error) { return true, u(ctx) }))
	}
	var err error
	for _, b := range branches { // only when all have begun
		_, failed := b.Get(ctx)
		err = errors.Join(err, failed)
	}
	return err
}

// snippet:end

// oneByOne makes the same undos in a loop, newest first.
func oneByOne(ctx workflow.Ctx, undo []func(workflow.Ctx) error) (err error) {
	for _, u := range slices.Backward(undo) {
		err = errors.Join(err, u(ctx))
	}
	return err
}

// snippet:trip
// patient is for money that is owed: the bank may be down for days.
var patient = workflow.Retry(workflow.RetryPolicy{Initial: time.Hour, Max: 6 * time.Hour, Until: 30 * 24 * time.Hour})

// CallOff takes the money for each part of a trip, and gives all of it back, since a storm comes.
func CallOff(charge, refund workflow.Action[string, string], back func(workflow.Ctx, []func(workflow.Ctx) error) error) workflow.Flow[[]string, string] {
	return workflow.Define("trip.off", func(ctx workflow.Ctx, parts []string) (string, error) {
		var undo []func(workflow.Ctx) error
		for _, part := range parts {
			receipt, err := workflow.Do(ctx, "charge-"+part, charge, part)
			if err != nil {
				return "", err
			}
			charged, _ := workflow.LastCall(ctx)
			undo = append(undo, func(ctx workflow.Ctx) error { // the Ctx of the branch it runs in
				_, err := workflow.Do(workflow.Compensating(ctx, charged), "refund-"+part, refund, receipt, patient, // the receipt says which charge
					workflow.Timeout(time.Minute)) // a bank that hangs holds up the next try of the others
				return err
			})
		}
		return "called off", back(ctx, undo)
	})
}

// snippet:end

// bank is asked by several branches at once. It does not answer for one of them until a time.
type bank struct {
	name   string
	clk    clock.Clock
	closed string
	until  time.Time

	mu   sync.Mutex
	done map[string]time.Time // by what it was asked for
}

func (b *bank) Name() string { return b.name }
func (b *bank) Keyed() bool  { return true }

func (b *bank) Run(ctx context.Context, what string) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New(b.name + ": called outside a flow, so there is no key")
	}
	return b.post(key, what)
}

// post stands for the request to the bank, with its key.
func (b *bank) post(_, what string) (string, error) {
	if what == b.closed && b.clk.Now().Before(b.until) {
		return "", errors.New("the bank does not answer")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.done[what].IsZero() {
		b.done[what] = b.clk.Now()
	}
	return b.name + "-" + what, nil
}

func runBranches(ctx context.Context, w io.Writer) error {
	storm := time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)
	parts := []string{"ferry", "cabin", "hotel"}
	for _, way := range []struct {
		name string
		back func(workflow.Ctx, []func(workflow.Ctx) error) error
	}{{"one after another", oneByOne}, {"each in a branch", giveBack}} {
		clk := clock.NewFake(storm)
		charge := &bank{name: "charge", clk: clk, done: map[string]time.Time{}}
		refund := &bank{name: "refund", clk: clk, done: map[string]time.Time{}, closed: "charge-hotel", until: storm.Add(48 * time.Hour)}
		out, err := workflow.RunInline(ctx, CallOff(charge, refund, way.back), parts, workflow.Clock(clk))
		if err != nil {
			return err
		}
		fmt.Fprintf(w, "%s, %s:\n", out, way.name)
		for _, part := range parts {
			fmt.Fprintf(w, "  %s is paid back after %v\n", part, refund.done["charge-"+part].Sub(storm))
		}
	}
	return nil
}
