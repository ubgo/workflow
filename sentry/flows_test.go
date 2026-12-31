package sentry_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ubgo/workflow"
)

type card struct{ Number string }

const secret = "4111-1111-1111-1111"

var errDeclined = errors.New("declined")

// charging fails its one call on every try, three tries in all.
var charging = workflow.Define("charging", func(ctx workflow.Ctx, in card) (string, error) {
	return workflow.Run(ctx, "charge", func(context.Context) (string, error) { return "", errDeclined },
		workflow.Retry(workflow.RetryPolicy{Attempts: 3, Initial: time.Second}))
})

// job is a plain job: it fails with no saved call, so only its body tried.
var job = workflow.Define("mailer", func(ctx workflow.Ctx, in card) (string, error) {
	return "", errors.New("smtp down")
})

// panicky panics in its body, a nil map write, as deep in its stack as its
// input is long: one panic, many stacks.
var panicky = workflow.Define("counter", func(ctx workflow.Ctx, in card) (string, error) {
	deep(len(in.Number))
	return "", nil
})

func deep(n int) {
	if n > 0 {
		deep(n - 1)
		return
	}
	var m map[string]int
	m["x"]++ //lint:ignore SA5000 the panic is the test
}

// wrapping wraps its failed call's error with the input, as a careless flow
// might.
var wrapping = workflow.Define("wrapping", func(ctx workflow.Ctx, in card) (string, error) {
	_, err := workflow.Run(ctx, "charge", func(context.Context) (string, error) { return "", errDeclined },
		workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
	return "", fmt.Errorf("charging %s: %w", in.Number, err)
})

// refusing is a child that refuses its card in its own error text, or
// panics with it when the number ends in 1.
var refusing = workflow.Define("refusing", func(ctx workflow.Ctx, in card) (string, error) {
	if strings.HasSuffix(in.Number, "1") {
		panic("card " + in.Number + " refused")
	}
	return "", fmt.Errorf("card %s refused", in.Number)
})

// paying calls refusing with its card.
var paying = workflow.Define("paying", func(ctx workflow.Ctx, in card) (string, error) {
	return workflow.Call(ctx, "pay", refusing, in)
})
