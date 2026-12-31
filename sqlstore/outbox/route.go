package outbox

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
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
	return Route{flow: fl.Name(), err: fl.Err(), start: func(ctx context.Context, h workflow.Host, input []byte, opts []workflow.StartOption) (workflow.RunRef, error) {
		var in In
		if err := json.Unmarshal(input, &in); err != nil {
			return workflow.RunRef{}, fmt.Errorf("outbox: decode the input of %s: %w", fl.Name(), err)
		}
		run, err := fl.Start(ctx, h, in, opts...)
		return run.Ref(), err
	}}
}

// run is the id of the run e starts, made from the entry's own ID: an entry
// delivered again finds its run by it, also when the run has ended and its key
// is free or another run's.
func (e *entry) run() workflow.RunID {
	sum := sha256.Sum256([]byte("outbox\x00" + e.flow + "\x00" + e.id))
	return workflow.RunID("r_" + hex.EncodeToString(sum[:16]))
}

// startOptions are the start options of e: its key, kept when Write was asked
// to or when it is the entry's own ID, and the other fields Write was given.
func (e *entry) startOptions() ([]workflow.StartOption, error) {
	opts := []workflow.StartOption{workflow.Key(e.id), workflow.Priority(int(e.priority))}
	if e.key.Valid {
		opts[0] = workflow.Key(e.key.String)
	}
	if !e.key.Valid || e.keepKey == 1 {
		opts = append(opts, workflow.KeepKey())
	}
	if e.runAt != 0 {
		opts = append(opts, workflow.At(dbx.FromNanos(e.runAt)))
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
