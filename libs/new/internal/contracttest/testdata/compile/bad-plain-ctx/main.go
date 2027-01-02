// A saved call outside a workflow: a plain context is not a workflow.Ctx.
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

func main() {
	_, _ = workflow.Do(context.Background(), "echo", echo{}, "hi")
}
