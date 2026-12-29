// A saved call on a context derived from the flow's: this program does not
// compile.
package main

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
)

// snippet:wrong
var Slow = workflow.Define("slow", func(ctx workflow.Ctx, id string) (string, error) {
	short, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	return workflow.Run(short, "fetch", func(ctx context.Context) (string, error) {
		return fetch(ctx, id)
	})
})

// snippet:end

func fetch(ctx context.Context, id string) (string, error) { return id, ctx.Err() }

func main() { _ = Slow }
