// A limit key computed from another type than the flow's input.
package main

import "github.com/ubgo/workflow"

type Ticket struct{ Agent string }

func main() {
	fl := workflow.Define("x", func(ctx workflow.Ctx, in int) (int, error) { return in, nil })
	_ = fl.LimitBy(1, func(t Ticket) string { return t.Agent })
}
