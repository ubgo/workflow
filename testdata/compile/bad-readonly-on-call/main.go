// ReadOnly on Call does not compile: a child run is a run, not a read
// (fresh review 6, m4).
package main

import workflow "github.com/ubgo/workflow"

var child = workflow.Define("child", func(ctx workflow.Ctx, in string) (string, error) { return in, nil })

var _ = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	return workflow.Call(ctx, "c", child, in, workflow.ReadOnly())
})

func main() {}
