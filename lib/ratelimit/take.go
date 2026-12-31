package ratelimit

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/ubgo/workflow"
)

// waitSuffix names a Hold's wait: id+waitSuffix.
const waitSuffix = ".wait"

// maxIDLen is the workflow package's limit on a call id, in bytes
// (TestWaitIDLimitIsTheCore pins the two together).
const maxIDLen = 128

// waitRetry is the wait's own policy: one try, no Until. The wait only
// snoozes, which spends no try, so it never needs a second one.
var waitRetry = workflow.RetryPolicy{Attempts: 1}

// drawIn is the saved input of a Hold's draw.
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
// others for its slot, the over-count the package doc names.
func (draw) NoEffect() bool { return true }

// A rehearsal draws nothing: it makes no limited call either.
func (draw) CanDryRun() bool { return true }

func (a draw) DryRun(context.Context, drawIn) (time.Time, error) { return a.l.clk.Now(), nil }

// waitIn is the saved input of a Hold's wait.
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

// Hold reserves cost in key's bucket and holds the run until its slot is due.
// It is flow code; the limited call comes right after it:
//
//	if err := ratelimit.Hold(ctx, "order.limit", shopify, shop, 1); err != nil {
//		return err
//	}
//	order, err := workflow.Do(ctx, "order", getOrder, id)
//
// It makes two saved calls, id for the draw and id+".wait" for the wait, so a
// pass that replays them draws nothing and waits for nothing more. The level may
// go above Capacity meanwhile. Hold works inside a workflow.Go branch, and id
// may repeat wherever a Do id may. Both calls have their own retry policy, so
// neither the flow's default nor its Until cuts a wait short.
//
// It returns a Permanent error wrapping workflow.ErrMisuse, before any call, for
// a cost that is below 0, NaN or infinite, for an id that ends in ".wait", and
// for one longer than 123 bytes. A cost above Capacity never fits: the draw
// fails with such an error, which is saved, and takes nothing. The body must
// return what Hold returns.
//
// It pays for one request: see the package doc for a call that is retried.
func Hold(ctx workflow.Ctx, id string, l *Limit, key string, cost float64) error {
	if !(cost >= 0) || math.IsInf(cost, 0) { // never valid, whatever the bucket: safe on replay too
		return workflow.Permanent(fmt.Errorf("%w: ratelimit: cost %v is not a finite number from 0", workflow.ErrMisuse, cost))
	}
	if strings.HasSuffix(id, waitSuffix) {
		return workflow.Permanent(fmt.Errorf("%w: ratelimit: id %.20q... ends in %q, which Hold keeps for its wait", workflow.ErrMisuse, id, waitSuffix))
	}
	if len(id)+len(waitSuffix) > maxIDLen {
		return workflow.Permanent(fmt.Errorf("%w: ratelimit: id %.20q... is %d bytes; Hold adds %q, and a call id holds at most %d", workflow.ErrMisuse, id, len(id), waitSuffix, maxIDLen))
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
