// A home-made Ctx: the interface has an unexported method, so no type outside the package can satisfy it.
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

type myCtx struct{ context.Context }

func (myCtx) flowScope() {}

func main() {
	var c workflow.Ctx = myCtx{context.Background()}
	_ = c
}
