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
	start func(ctx context.Context, h workflow.Host, input []byte, opts []workflow.StartOption) error
}

// Target is the Route that starts fl's entries: it decodes the kept input
// into In and calls fl.Start, so the run is started exactly as the app
// would start it (the flow's version, queue and limits).
func Target[In, Out any](fl workflow.Flow[In, Out]) Route {
	return Route{flow: fl.Name(), err: fl.Err(), start: func(ctx context.Context, h workflow.Host, input []byte, opts []workflow.StartOption) error {
		var in In
		if err := json.Unmarshal(input, &in); err != nil {
			return fmt.Errorf("outbox: decode the input of %s: %w", fl.Name(), err)
		}
		_, err := fl.Start(ctx, h, in, opts...)
		return err
	}}
}

// startOptions are the start options of e: its key, always kept, and the
// fields Write was given.
func (e *entry) startOptions() ([]workflow.StartOption, error) {
	key := e.id
	if e.key.Valid {
		key = e.key.String
	}
	opts := []workflow.StartOption{workflow.Key(key), workflow.KeepKey(), workflow.Priority(int(e.priority))}
	if e.runAt != 0 {
		opts = append(opts, workflow.At(fromNanos(e.runAt)))
	}
	if e.queue != "" {
		opts = append(opts, workflow.Queue(e.queue))
	}
	labels, err := e.labelMap()
	if len(labels) > 0 {
		opts = append(opts, workflow.Labels(labels))
	}
	return opts, err
}
