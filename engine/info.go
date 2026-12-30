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
	return workflow.RunInfo{Ref: workflow.RunRef{Flow: row.Flow, ID: row.ID}, Flow: row.Flow, Version: row.Version, Tick: row.Tick.UTC(),
		Labels: row.Labels, Generation: row.Generation, PrevPin: row.PrevPin, Instance: row.Instance, Attempt: row.Attempt, Pin: row.Pin,
		Status: row.Status, WaitingFor: waitsFor(row), NextAt: row.DueAt, Records: row.Records, Progress: row.Progress,
		Created: row.Created, Ended: row.Ended}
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

// Wait implements workflow.Host: it returns once the run is done, cancelled,
// failed or changed. A change in this process wakes it at once; another
// process's change is seen at the next poll. A key that is not kept is refused
// (target): between two polls another run may take it.
func (e *Engine) Wait(ctx context.Context, ref workflow.RunRef) (workflow.Outcome, error) {
	for {
		wake := e.wake.C()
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
		case <-t.C():
		}
		t.Stop()
	}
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
