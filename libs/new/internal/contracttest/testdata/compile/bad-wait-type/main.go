// Wrong signal type on Wait: approval carries a Decision, not a bool.
package main

import (
	"context"

	workflow "github.com/ubgo/workflow"
)

type echo struct{}

func (echo) Name() string                                    { return "echo" }
func (echo) Run(_ context.Context, s string) (string, error) { return s, nil }

type Decision struct{ Approved bool }

var approval = workflow.NewSignal[Decision]("approval")

var flow = workflow.Define("f", func(ctx workflow.Ctx, in string) (bool, error) {
	var ok bool
	ok, err := workflow.Wait(ctx, "approval", approval)
	return ok, err
})

func main() { _, _ = flow, context.Background }
