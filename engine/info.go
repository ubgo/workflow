package engine

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/internal/lookup"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// Info implements workflow.Host.
func (e *Engine) Info(ctx context.Context, ref workflow.RunRef) (workflow.RunInfo, error) {
	row, err := lookup.Run(ctx, e.be, ref)
	if err != nil {
		return workflow.RunInfo{}, err
	}
	return infoOf(row), nil // who holds a full limit is limits.WaitOf's answer
}

// infoOf describes a run from its row.
func infoOf(row backend.RunRow) workflow.RunInfo {
	return workflow.RunInfo{
		Ref:        workflow.RunRef{Flow: row.Flow, ID: row.ID},
		Flow:       row.Flow,
		Version:    row.Version,
		Tick:       row.Tick.UTC(),
		Labels:     row.Labels,
		Generation: row.Generation,
		PrevPin:    row.PrevPin,
		Instance:   row.Instance,
		Attempt:    row.Attempt,
		Pin:        row.Pin,
		Status:     row.Status,
		WaitingFor: waitsFor(row),
		NextAt:     row.DueAt,
		Records:    row.Records,
		Progress:   row.Progress,
		Created:    row.Created,
		Ended:      row.Ended,
	}
}

// waitsFor says what a run waits for, a full limit first.
func waitsFor(row backend.RunRow) string {
	if row.FullKey != "" {
		return "a slot of limit " + row.FullKey
	}
	return waitingFor(row.Waits)
}

// waitingFor says what a parked run waits for, in words.
func waitingFor(ws []journal.Waiting) string {
	var out []string
	for _, w := range ws {
		switch {
		case w.Signal != "":
			out = append(out, "signal "+w.Signal)
		case w.Child != "":
			out = append(out, "child "+w.Child)
		case w.Try > 0:
			out = append(out, fmt.Sprintf("retry %d of %d at %s", w.Try, w.Tries, w.Until.Format(time.RFC3339)))
		case !w.Until.IsZero():
			out = append(out, "sleep until "+w.Until.Format(time.RFC3339))
		default:
			out = append(out, string(w.Kind)+" "+w.Key)
		}
	}
	return strings.Join(out, ", ")
}

// maxLookGap is the longest Wait puts off a look after a notice.
const maxLookGap = 50 * time.Millisecond

// lookGap is how long after its last look a Wait that began waited ago looks
// again when it hears a notice: at once at first, so a short run's result is not
// late, then an eighth of that time. A notice names no run, so on a busy database
// each one would make every waiting caller read its run.
func lookGap(waited time.Duration) time.Duration { return min(waited/8, maxLookGap) }

// Wait implements workflow.Host: it returns once the run is done, cancelled,
// failed or changed. A notice wakes it, of a change in this process or, with a
// backend that notifies and a worker here that listens, in another; without one
// it looks at every poll. A key that is not kept is refused
// (target): between two polls another run may take it.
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

// lastLook is how long before its ctx ends a Wait looks at once again: what a
// notice told of is not lost to the pause after it.
const lastLook = 10 * time.Millisecond

// pause waits d of real time, but not past the poll nor the last look before ctx
// ends, or answers why ctx ended.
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
