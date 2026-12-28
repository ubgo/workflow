package ratelimit

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/ubgo/workflow"
)

// waitSuffix names a Take's wait: id+waitSuffix.
const waitSuffix = ".wait"

// maxIDLen is the workflow package's limit on a call id, in bytes
// (TestWaitIDLimitIsTheCore pins the two together).
const maxIDLen = 128

// waitRetry is the wait's own policy: one try, no Until. The wait only
// snoozes, which spends no try, so it never needs a second one.
var waitRetry = workflow.RetryPolicy{Attempts: 1}

// drawIn is the saved input of a Take's draw.
type drawIn struct {
	Key  string  `json:"key"`
	Cost float64 `json:"cost"`
}

// draw reserves the next slot in a bucket and returns when it is due.
type draw struct{ l *Limit }

func (draw) Name() string { return "ratelimit.take" }

func (a draw) Run(ctx context.Context, in drawIn) (time.Time, error) {
	// Checked here, on the new call only: a saved draw answers from its record,
	// so a Capacity lowered later never fails a run that drew under the old one.
	if err := a.l.checkCost(in.Cost); err != nil {
		return time.Time{}, err
	}
	now := a.l.clk.Now()
	wait, err := a.l.store.Reserve(ctx, in.Key, a.l.spec, in.Cost, now)
	if err != nil {
		return time.Time{}, err
	}
	return now.Add(wait), nil
}

// NoEffect says a draw leaves nothing to undo or repeat: undo needs no undo
// action for it, and a reset preview never flags it. A draw does change the
// shared bucket, yet there is nothing to give back: a reservation is spent by
// the time it is due, and one made by a run that never calls only slows the
// others for its slot, the over-count Take's doc names.
func (draw) NoEffect() bool { return true }

// A rehearsal draws nothing: it makes no limited call either.
func (draw) CanDryRun() bool { return true }

func (a draw) DryRun(context.Context, drawIn) (time.Time, error) { return a.l.clk.Now(), nil }

// waitIn is the saved input of a Take's wait.
type waitIn struct {
	Due time.Time `json:"due"`
}

// wait snoozes until a drawn slot is due.
type wait struct{ l *Limit }

func (wait) Name() string { return "ratelimit.wait" }

func (a wait) Run(_ context.Context, in waitIn) (struct{}, error) {
	if d := in.Due.Sub(a.l.clk.Now()); d > 0 {
		return struct{}{}, workflow.Snooze(d)
	}
	return struct{}{}, nil
}

func (wait) NoEffect() bool { return true }

// A rehearsal does not wait.
func (wait) CanDryRun() bool { return true }

func (wait) DryRun(context.Context, waitIn) (struct{}, error) { return struct{}{}, nil }

// Take is flow code before a limited call. It makes two saved calls: id draws
// cost from key's bucket, reserving the next slot at once (the level may go
// above Capacity, as in GCRA) and saving when that slot is due; id+".wait"
// then holds the run with workflow.Snooze until the slot is due. Call the
// limited action right after it:
//
//	if err := ratelimit.Take(ctx, "order.limit", shopify, shop, 1); err != nil {
//		return err
//	}
//	order, err := workflow.Do(ctx, "order", getOrder, id)
//
// id is the caller's, so it stays unique inside workflow.Go branches (Take
// works there: it makes only Do calls) and never meets an app's own call; it
// may repeat in a loop outside a branch, as a Do id may. A burst of runs
// queues in slot order, each waiting once, without spending a try or holding
// a worker. Both results are saved, so a pass that replays them draws
// nothing and waits for nothing more.
//
// The wait snoozes once when the host and the Limit read the same clock
// (WithClock: give it the host's). A host that wakes the run early (its clock
// ahead of the Limit's, or a wake time it rounds down) snoozes again for what
// is left; each such snooze counts toward the workflow package's limit of 100
// per call, so keep the two clocks the same.
//
// Both calls carry their own retry policy, never the flow's default, so a
// flow's Until never cuts a wait short: the draw retries a store error under
// the Limit's draw policy (WithDrawRetry), and the wait has no Until (it only
// snoozes, and fails no try).
//
// The bucket over-counts, never under-counts: a worker that dies after the
// draw and before its result is saved draws again when the run is taken
// back; a run cancelled while it waits keeps its reservation; and a reset to
// before the Take draws again.
//
// Take covers one pass of its call site only. The limited call's own
// retries, and a reset from the limited call or from anything after the
// Take, keep the saved draw and wait and draw nothing again: a mass reset
// after an upstream outage would reach the upstream unthrottled. A call that
// is retried or may be reset draws inside its action instead, with
// Limit.TakeOrSnooze: every try draws (a burst snoozes and polls rather than
// queueing in slot order).
//
// The suffix ".wait" is reserved: an id that ends in ".wait" is refused
// before any call, so Take(ctx, "a.wait", ...) never meets the wait of
// Take(ctx, "a", ...), and so is an id for which id+".wait" is not a valid
// call id (longer than 128 bytes). A cost below 0,
// NaN or infinite is refused before any call. A cost above Capacity can never
// fit: it fails the draw's call, drawing nothing, and that failure is saved,
// so a replay returns it again; a draw saved earlier replays its result even
// after Capacity is lowered below its cost. Each is a Permanent error
// wrapping workflow.ErrMisuse.
//
// These refusals are errors Take returns, not a halt of the pass: the core
// gives a library no way to fail the run whatever the body does. The body
// must return them, as it returns any error of Take.
func Take(ctx workflow.Ctx, id string, l *Limit, key string, cost float64) error {
	if !(cost >= 0) || math.IsInf(cost, 0) { // never valid, whatever the bucket: safe on replay too
		return workflow.Permanent(fmt.Errorf("%w: ratelimit: cost %v is not a finite number from 0", workflow.ErrMisuse, cost))
	}
	if strings.HasSuffix(id, waitSuffix) {
		return workflow.Permanent(fmt.Errorf("%w: ratelimit: id %.20q... ends in %q, which Take keeps for its wait", workflow.ErrMisuse, id, waitSuffix))
	}
	if len(id)+len(waitSuffix) > maxIDLen {
		return workflow.Permanent(fmt.Errorf("%w: ratelimit: id %.20q... is %d bytes; Take adds %q, and a call id holds at most %d", workflow.ErrMisuse, id, len(id), waitSuffix, maxIDLen))
	}
	due, err := workflow.Do(ctx, id, draw{l}, drawIn{Key: key, Cost: cost}, workflow.Retry(l.drawRetry))
	if err != nil {
		return err
	}
	_, err = workflow.Do(ctx, id+waitSuffix, wait{l}, waitIn{Due: due}, workflow.Retry(waitRetry))
	return err
}

// checkCost refuses a cost the bucket can never hold.
func (l *Limit) checkCost(cost float64) error {
	if !(cost >= 0 && cost <= l.spec.Capacity) || math.IsNaN(cost) {
		return workflow.Permanent(fmt.Errorf("%w: ratelimit: cost %v is outside 0..%v", workflow.ErrMisuse, cost, l.spec.Capacity))
	}
	return nil
}
