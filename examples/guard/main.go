// Command guard refuses a start that does not say who made it. It is the code
// of docs/libraries/guard.md.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/lib/guard"
	"github.com/ubgo/workflow/memory"
)

// snippet:source
type sourceKey struct{}

// From says who starts the runs that are started with this ctx.
func From(ctx context.Context, source string) context.Context {
	return context.WithValue(ctx, sourceKey{}, source)
}

// sourceFromCtx writes it into each start.
func sourceFromCtx(
	ctx context.Context, req workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error),
) (workflow.RunRef, error) {
	if s, ok := ctx.Value(sourceKey{}).(string); ok {
		req.Source = s
	}
	return next(ctx, req)
}

// snippet:end

// refund has no worker in this program, so nobody is paid. A real body pays with a
// workflow.Do, whose action sends workflow.CallKey to the bank.
var refund = workflow.Define("refund", func(ctx workflow.Ctx, order string) (string, error) {
	return "refunded " + order, nil
})

func run(ctx context.Context, w io.Writer) error {
	// snippet:engine
	eng := engine.New(memory.New(),
		engine.InterceptStart(sourceFromCtx, guard.RequireSource("web", "support")))
	// snippet:end
	// snippet:starts
	_, err := refund.Start(From(ctx, "support"), eng, "order-1", workflow.Key("refund-order-1"), workflow.KeepKey()) // once for each order
	fmt.Fprintln(w, "support:", err)

	_, err = refund.Start(ctx, eng, "order-2")
	fmt.Fprintln(w, "nobody:", err)

	_, err = refund.Start(From(ctx, "suport"), eng, "order-3")
	fmt.Fprintln(w, "a typo:", errors.Is(err, guard.ErrSource))
	// snippet:end
	// snippet:query
	page, err := eng.Query(ctx, backend.RunQuery{Flow: "refund"})
	if err != nil {
		return err
	}
	for _, r := range page.Runs {
		fmt.Fprintln(w, "a run of", r.Flow, "started by", r.Source)
	}
	// snippet:end
	return nil
}

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
}
