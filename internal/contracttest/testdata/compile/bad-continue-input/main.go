// A next generation started with another type than the flow's input.
package main

import "github.com/ubgo/workflow"

func main() {
	fl := workflow.Ref[int, int]("x")
	_ = workflow.Define("x", func(ctx workflow.Ctx, in int) (int, error) {
		return 0, fl.ContinueAsNew(ctx, "state")
	})
}
