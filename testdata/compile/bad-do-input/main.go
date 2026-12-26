// Wrong input type: echo takes a string, the flow passes an int.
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

var flow = workflow.Define("f", func(ctx workflow.Ctx, in int) (string, error) {
	return workflow.Do(ctx, "echo", echo{}, in)
})

func main() { _, _ = flow, context.Background }
