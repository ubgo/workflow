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

// drawInput is the saved input of a Hold's draw.
type drawInput struct {
	Key  string  `json:"key"`
	Cost float64 `json:"cost"`
}

// drawAction reserves the next slot in a bucket and returns when it is due.
type drawAction struct{ limit *Limit }

func (drawAction) Name() string { return "ratelimit.take" }

func (a drawAction) Run(ctx context.Context, in drawInput) (time.Time, error) {
	// Checked here, on the new call only: a saved draw answers from its record,
	// so a Capacity lowered later never fails a run that drew under the old one.
	if err := a.limit.checkCost(in.Cost); err != nil {
		return time.Time{}, err
	}
	now := a.limit.clock.Now()
	wait, err := a.limit.store.Reserve(ctx, in.Key, a.limit.spec, in.Cost, now)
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
func (drawAction) NoEffect() bool { return true }

// A rehearsal draws nothing: it makes no limited call either.
func (drawAction) CanDryRun() bool { return true }

func (a drawAction) DryRun(context.Context, drawInput) (time.Time, error) {
	return a.limit.clock.Now(), nil
}

// waitInput is the saved input of a Hold's wait.
type waitInput struct {
	Due time.Time `json:"due"`
}

// waitAction snoozes until a drawn slot is due.
type waitAction struct{ limit *Limit }

func (waitAction) Name() string { return "ratelimit.wait" }

func (a waitAction) Run(_ context.Context, in waitInput) (struct{}, error) {
	if d := in.Due.Sub(a.limit.clock.Now()); d > 0 {
		return struct{}{}, workflow.Snooze(d)
	}
	return struct{}{}, nil
}

func (waitAction) NoEffect() bool { return true }

// A rehearsal does not wait.
func (waitAction) CanDryRun() bool { return true }

func (waitAction) DryRun(context.Context, waitInput) (struct{}, error) { return struct{}{}, nil }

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
// a cost that is below 0, NaN or infinite, for a key that is not UTF-8 or has a zero
// byte, for an id that ends in ".wait", and
// for one longer than 123 bytes. A cost above Capacity never fits: the draw
// fails with such an error, which is saved, and takes nothing. The body must
// return what Hold returns.
//
// It pays for one request: see the package doc for a call that is retried.
func Hold(ctx workflow.Ctx, id string, l *Limit, key string, cost float64) error {
	if !(cost >= 0) || math.IsInf(cost, 0) { // never valid, whatever the bucket: safe on replay too
		return workflow.Permanent(fmt.Errorf("%w: ratelimit: cost %v is not a finite number from 0", workflow.ErrMisuse, cost))
	}
	if err := checkKey(key); err != nil {
		return err
	}
	if strings.HasSuffix(id, waitSuffix) {
		return workflow.Permanent(fmt.Errorf("%w: ratelimit: id %.20q... ends in %q, which Hold keeps for its wait", workflow.ErrMisuse, id, waitSuffix))
	}
	if len(id)+len(waitSuffix) > maxIDLen {
		return workflow.Permanent(fmt.Errorf("%w: ratelimit: id %.20q... is %d bytes; Hold adds %q, and a call id holds at most %d", workflow.ErrMisuse, id, len(id), waitSuffix, maxIDLen))
	}
	due, err := workflow.Do(ctx, id, drawAction{l}, drawInput{Key: key, Cost: cost}, workflow.Retry(l.drawRetry))
	if err != nil {
		return err
	}
	_, err = workflow.Do(ctx, id+waitSuffix, waitAction{l}, waitInput{Due: due}, workflow.Retry(waitRetry))
	return err
}
