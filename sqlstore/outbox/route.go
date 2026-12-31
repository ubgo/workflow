package outbox

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/ubgo/workflow"
)

// Route starts the entries of one flow. Build it with Target.
type Route struct {
	flow  string
	err   error
	start func(ctx context.Context, h workflow.Host, input []byte, opts []workflow.StartOption) (workflow.RunRef, error)
}

// Target is the Route that starts fl's entries: it decodes the kept input
// into In and calls fl.Start, so the run is started exactly as the app
// would start it (the flow's version, queue and limits).
func Target[In, Out any](fl workflow.Flow[In, Out]) Route {
	start := func(ctx context.Context, h workflow.Host, input []byte, opts []workflow.StartOption) (workflow.RunRef, error) {
		var in In
		if err := json.Unmarshal(input, &in); err != nil {
			return workflow.RunRef{}, fmt.Errorf("outbox: decode the input of %s: %w", fl.Name(), err)
		}
		run, err := fl.Start(ctx, h, in, opts...)
		return run.Ref(), err
	}
	return Route{flow: fl.Name(), err: fl.Err(), start: start}
}
