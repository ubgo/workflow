package engine

import (
	"context"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// maxLookGap is the longest time Wait lets pass between a notice and its next
// read.
const maxLookGap = 50 * time.Millisecond

// lookGap is how long after its last read a Wait that has waited so long reads
// again when it gets a notice: at once at first, so that the result of a short
// run is not late, then an eighth of that time. A notice does not name a run, so
// on a busy database every waiting caller would read its run at each one.
func lookGap(waited time.Duration) time.Duration { return min(waited/8, maxLookGap) }

// Wait returns when the run has stopped: done, cancelled, failed or changed. The
// last two are not the end of a run, since a person can still continue it. Most
// programs call Wait of the flow, which decodes the result. When ctx ends first,
// it returns the cause of ctx, and the run goes on.
//
// It hears of an end at once when a worker of this process made it, or one of
// another process on a backend that notifies; else it looks at every Poll. It
// returns ErrNotFound when there is no such run, ErrRunEnded when only the run's
// kept key is left, and ErrMisuse for a ref by a key that is not kept: a later
// run may hold it.
func (e *Engine) Wait(ctx context.Context, ref workflow.RunRef) (workflow.Outcome, error) {
	// real time, as lookGap: it paces reads, and a test's clock may stand still
	began := time.Now()
	for {
		wake, looked := e.wake.changed(), time.Now()
		row, err := e.target(ctx, ref, "wait for the result")
		if err != nil {
			return workflow.Outcome{}, err
		}
		if row.Instance == "" {
			return workflow.Outcome{Status: row.Status}, prunedRun(row)
		}
		if row.Status.Stopped() {
			return e.outcomeOf(ctx, row)
		}
		t := e.opt.clock.NewTimer(e.opt.poll)
		select {
		case <-ctx.Done():
			t.Stop()
			return workflow.Outcome{}, context.Cause(ctx)
		case <-wake:
			if err := pause(ctx, lookGap(looked.Sub(began))-time.Since(looked), t.C()); err != nil {
				t.Stop()
				return workflow.Outcome{}, err
			}
		case <-t.C():
		}
		t.Stop()
	}
}

// lastLook is how long before its ctx ends a Wait reads once more, so that a
// change it already has notice of is not lost to the pause.
const lastLook = 10 * time.Millisecond

// pause waits d of real time, but not past the poll nor the last read before ctx
// ends. It returns why ctx ended, if it did.
func pause(ctx context.Context, d time.Duration, poll <-chan time.Time) error {
	if end, ok := ctx.Deadline(); ok {
		d = min(d, time.Until(end)-lastLook)
	}
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-poll:
	case <-t.C:
	}
	return nil
}

// outcomeOf is how a stopped run ended, its output opened through the codec.
func (e *Engine) outcomeOf(ctx context.Context, row backend.RunRow) (workflow.Outcome, error) {
	o := workflow.Outcome{Status: row.Status, Codes: e.opt.codes}
	if row.Status == workflow.StatusDone {
		info := journal.CodecInfo{Run: row.ID, RunKey: row.Key, Flow: row.Flow, Payload: journal.PayloadOutput, Labels: row.Labels}
		out, err := hostkit.Open(ctx, e.opt.codec, row.OutputCodec, info, row.Output)
		if err != nil {
			return o, fmt.Errorf("the output of run %s: %w", row.ID, err)
		}
		o.Output = out
	}
	if row.Err != nil {
		o.Error, o.Code, o.Type, o.Call = row.Err.Msg, row.Err.Code, row.Err.Type, row.Err.Call
	}
	return o, nil
}
