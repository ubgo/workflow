// Queue on Do does not compile: a queue routes a run, and a Do call is not
// a run (fresh review 6, m4).
package main

import (
	"context"

	workflow "github.com/ubgo/workflow"
)

type act struct{}

func (act) Name() string                                     { return "act" }
func (act) Run(_ context.Context, in string) (string, error) { return in, nil }

var _ = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	return workflow.Do(ctx, "x", act{}, in, workflow.Queue("gpu"))
})

func main() {}
