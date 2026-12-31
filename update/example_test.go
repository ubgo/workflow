package update_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/update"
)

// A page asks a running flow and shows its answer. The flow waits for a request and
// answers it with Reply; the page calls Ask, which returns that answer.
func Example() {
	type seat struct{ Row, Number int }
	reserve := workflow.NewSignal[update.Request[seat]]("reserve")

	// The flow: one run is one evening of a theatre.
	evening := workflow.Define("evening", func(ctx workflow.Ctx, show string) (int, error) {
		sold := map[seat]bool{}
		for range 3 {
			req, err := workflow.Wait(ctx, "next", reserve)
			if err != nil {
				return 0, err
			}
			_, err = update.Reply(ctx, req, func(_ context.Context, s seat) (bool, error) {
				fmt.Println(show, s, "free:", !sold[s])
				return !sold[s], nil
			})
			if err != nil {
				return 0, err
			}
			sold[req.Body] = true
		}
		return len(sold), nil
	}, workflow.Accepts(reserve))

	// The page, on an engine: update.Ask waits for the answer. host is
	// history.Of(eng), of package engine/history.
	_ = func(ctx context.Context, host update.Asker, tonight workflow.RunRef, s seat) (bool, error) {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		return update.Ask[seat, bool](ctx, host, tonight, reserve, s)
	}

	// Without an engine the requests are given by hand.
	requests := []string{`{"id":"1","body":{"Row":4,"Number":7}}`, `{"id":"2","body":{"Row":4,"Number":8}}`, `{"id":"3","body":{"Row":4,"Number":7}}`}
	next := func(context.Context, workflow.Waiting) ([]byte, error) {
		r := requests[0]
		requests = requests[1:]
		return []byte(r), nil
	}
	sold, err := workflow.RunInline(context.Background(), evening, "Hamlet", workflow.Answers(next))
	fmt.Println("sold", sold, err)
	// Output:
	// Hamlet {4 7} free: true
	// Hamlet {4 8} free: true
	// Hamlet {4 7} free: false
	// sold 2 <nil>
}

// price is a question to a running basket: put this in, what is the total now?
var price = workflow.NewSignal[update.Request[int]]("price")

// basket takes two prices and answers each with the new total.
var basket = workflow.Define("basket", func(ctx workflow.Ctx, customer string) (int, error) {
	total := 0
	for range 2 {
		req, err := workflow.Wait(ctx, "next", price)
		if err != nil {
			return 0, err
		}
		total, err = update.Reply(ctx, req, func(_ context.Context, cents int) (int, error) {
			fmt.Println("asked to add", cents)
			return total + cents, nil
		})
		if err != nil {
			return 0, err
		}
	}
	return total, nil
}, workflow.Accepts(price))

// The flow answers each request with a saved call. Here the two requests come
// from the option Answers; on an engine they come from Ask.
func ExampleReply() {
	requests := []string{`{"id": "a", "body": 4000}`, `{"id": "b", "body": 2550}`}
	next := func(context.Context, workflow.Waiting) ([]byte, error) {
		r := requests[0]
		requests = requests[1:]
		return []byte(r), nil
	}
	total, err := workflow.RunInline(context.Background(), basket, "alice", workflow.Answers(next))
	fmt.Println("total", total, err)
	// Output:
	// asked to add 4000
	// asked to add 2550
	// total 6550 <nil>
}

// This example is only compiled: it needs an engine, which this package does not
// import. The host is history.Of(eng), of package engine/history, and the ref is
// that of the running basket. The program in examples/update runs it.
func ExampleAsk() {
	add := func(ctx context.Context, host update.Asker, ref workflow.RunRef, cents int) (string, error) {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		total, err := update.Ask[int, int](ctx, host, ref, price, cents)
		switch {
		case errors.Is(err, update.ErrNoReply):
			return "no answer: look at the basket before you ask again", nil
		case err != nil:
			return "", err // after a timeout the basket may still take it
		}
		return fmt.Sprintf("the total is %d", total), nil
	}
	_ = add
}
