package engine

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/internal/lookup"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// Get reads the row of a run: its status, version, limits, timing and result,
// but not its history (engine/history reads that). A ref with an id names the
// run; one with a flow and a key names the run that holds the key now. It
// returns ErrNotFound when there is none, and ErrMisuse for a ref with neither.
//
// Of a run that was pruned and whose key is kept, only that key is left: the row then
// has the ID, the Flow, the Key, the InputFP and the last Status, and an empty Instance.
func (e *Engine) Get(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	return lookup.Run(ctx, e.be, ref)
}

// Info reads what the app may want to show of a run: its status, what it waits
// for and until when, its progress and its times. It returns ErrNotFound when
// there is no such run. limits.WaitOf says who holds a limit that the run waits
// for. Of a pruned run whose key is kept it has the Ref, the Flow and the last Status
// alone, and Instance is empty (Get).
//
// The progress is opened through the engine's Codec, as a result is. When that does
// not work, since a key is missing or a key service is away, Progress is nil and the
// log says why, once a minute at most for all runs; the rest is there.
func (e *Engine) Info(ctx context.Context, ref workflow.RunRef) (workflow.RunInfo, error) {
	row, err := lookup.Run(ctx, e.be, ref)
	if err != nil {
		return workflow.RunInfo{}, err
	}
	info := infoOf(row) // who holds a full limit is limits.WaitOf's answer
	if len(row.Progress) > 0 {
		if info.Progress, err = e.openOutput(ctx, row, row.ProgressCodec, row.Progress); err != nil {
			if ctx.Err() != nil {
				return workflow.RunInfo{}, context.Cause(ctx)
			}
			if leftOut, ok := e.unopened.line(); ok {
				e.logf(slog.LevelWarn, "the progress of a run does not open", "run", row.ID, "flow", row.Flow, "left_out", leftOut, "err", err)
			}
		}
	}
	return info, nil
}

// seldom lets one line of the log through in a minute: a page that asks for a run each second
// would fill the log. Real time, since a test's clock may stand still.
type seldom struct {
	mu      sync.Mutex
	next    time.Time
	leftOut int
}

// line reports whether the line may be written now, and how many were left out before it.
func (s *seldom) line() (leftOut int, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if now.Before(s.next) {
		s.leftOut++
		return 0, false
	}
	leftOut, s.leftOut, s.next = s.leftOut, 0, now.Add(time.Minute)
	return leftOut, true
}

// infoOf describes a run from its row, but for the progress, which has to be opened.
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
			out = append(out, retryOf(w)+" at "+w.Until.Format(time.RFC3339))
		case !w.Until.IsZero():
			out = append(out, "sleep until "+w.Until.Format(time.RFC3339))
		default:
			out = append(out, string(w.Kind)+" "+w.Key)
		}
	}
	return strings.Join(out, ", ")
}

// retryOf is "retry 2 of 5", or "retry 2" when the policy names no number of
// tries.
func retryOf(w journal.Waiting) string {
	if w.Tries <= 0 {
		return fmt.Sprintf("retry %d", w.Try)
	}
	return fmt.Sprintf("retry %d of %d", w.Try, w.Tries)
}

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
// programs call [workflow.Handle.Result], which decodes the result. When ctx ends first,
// it returns the cause of ctx, and the run goes on.
//
// It hears of an end at once when a worker of this process made it, or one of
// another process on a backend that notifies; else it looks at every Poll. A look that
// gets no answer within one Lease is given up, and it looks again. It
// returns ErrNotFound when there is no such run, ErrRunEnded when only the run's
// kept key is left, and ErrMisuse for a ref by a key that is not kept: a later
// run may hold it.
func (e *Engine) Wait(ctx context.Context, ref workflow.RunRef) (workflow.Outcome, error) {
	// real time, as lookGap: it paces reads, and a test's clock may stand still
	began := time.Now()
	for {
		wake, looked := e.wake.changed(), time.Now()
		look, cancel := e.bounded(ctx)
		row, err := e.target(look, ref, "wait for the result")
		late := err != nil && look.Err() != nil // the read was cut off: err may be the driver's own
		cancel()
		switch {
		case late && ctx.Err() != nil:
			return workflow.Outcome{}, context.Cause(ctx)
		case late: // a connection that died without a word: the next look takes another
			e.logf(slog.LevelWarn, "waiting for a run: no answer within one lease; looking again", "run", ref.ID, "flow", ref.Flow, "err", err)
		case err != nil:
			return workflow.Outcome{}, err
		case row.Instance == "":
			return workflow.Outcome{Status: row.Status}, prunedRun(row)
		case row.Status.Stopped():
			o, err := e.outcomeOf(ctx, row)
			return o, hostkit.WhyEnded(context.Cause(ctx), err, workflow.ErrDecode)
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
		out, err := e.openOutput(ctx, row, row.OutputCodec, row.Output)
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

// openOutput is the plain JSON of b, the output or the progress of a run, which the
// codec of that name wrote.
func (e *Engine) openOutput(ctx context.Context, row backend.RunRow, codec string, b []byte) ([]byte, error) {
	info := journal.CodecInfo{Run: row.ID, RunKey: row.Key, Flow: row.Flow, Payload: journal.PayloadOutput, Labels: row.Labels}
	return hostkit.Open(ctx, e.opt.codec, codec, info, b)
}
