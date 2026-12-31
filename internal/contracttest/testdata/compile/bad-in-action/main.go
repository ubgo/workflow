// A saved call inside a Run function, through the context it gets.
package main

import (
	"context"

	"github.com/ubgo/workflow"
)

func main() {
	_ = workflow.Define("x", func(ctx workflow.Ctx, in int) (int, error) {
		return workflow.Run(ctx, "x", func(c context.Context) (int, error) {
			return workflow.Run(c, "y", func(context.Context) (int, error) { return in, nil })
		})
	})
}
