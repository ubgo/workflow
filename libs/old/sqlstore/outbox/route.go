package outbox

import (
	"context"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/hostkit"
)

// Route tells a relay how to start the entries of one flow. Target makes it: a relay
// refuses the zero Route.
type Route struct {
	flow  string
	err   error
	start func(ctx context.Context, h workflow.Host, input []byte, opts []workflow.StartOption) (workflow.RunRef, error)
}

// Target is the Route of fl. The relay starts its entries with fl.Start, so with the
// version, the queue and the limits fl has in the relay's process, not those it had
// where Write was called. A field of the input that fl's type does not have is dropped.
func Target[In, Out any](fl workflow.Flow[In, Out]) Route {
	start := func(ctx context.Context, h workflow.Host, input []byte, opts []workflow.StartOption) (workflow.RunRef, error) {
		var in In
		if err := hostkit.Decode(input, &in); err != nil { // Start would save the zero of a missing field as if it was given
			return workflow.RunRef{}, fmt.Errorf("outbox: decode the input of %s: %w", fl.Name(), err)
		}
		run, err := fl.Start(ctx, h, in, opts...)
		return run.Ref(), err
	}
	return Route{flow: fl.Name(), err: fl.Err(), start: start}
}
