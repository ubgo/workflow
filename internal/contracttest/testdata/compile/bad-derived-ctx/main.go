// A saved call with a context derived from the flow's: its wall-clock deadline
// could not be replayed.
package main

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
)

func main() {
	_ = workflow.Define("x", func(ctx workflow.Ctx, in int) (int, error) {
		c, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		return workflow.Run(c, "x", func(context.Context) (int, error) { return in, nil })
	})
}
