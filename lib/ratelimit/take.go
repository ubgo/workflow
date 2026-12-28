package ratelimit

import (
	"context"
	"fmt"
	"math"

	"github.com/ubgo/workflow"
)

// takeID is the call id of every Take. It may repeat in a loop: the key and
// cost go in the call's input, which is saved and compared on every pass.
const takeID = "ratelimit"

// takeIn is a Take's saved input.
type takeIn struct {
	Key  string  `json:"key"`
	Cost float64 `json:"cost"`
}

// take is the action a Take runs: it reserves the cost, or snoozes while the
// bucket has no room.
type take struct{ l *Limit }

func (take) Name() string { return "ratelimit.take" }

func (a take) Run(ctx context.Context, in takeIn) (struct{}, error) {
	return struct{}{}, a.l.TakeOrSnooze(ctx, in.Key, in.Cost)
}

// NoEffect says a take leaves nothing to undo or repeat: undo needs no undo
// action for it, and a reset preview never flags it.
func (take) NoEffect() bool { return true }

// CanDryRun and DryRun let a rehearsal pass a take without drawing from the
// bucket, since the rehearsal makes no limited call either.
func (take) CanDryRun() bool { return true }

func (take) DryRun(context.Context, takeIn) (struct{}, error) { return struct{}{}, nil }

// Take is flow code before a limited call: a saved call that reserves cost in
// key's bucket, holding the run with workflow.Snooze while the bucket has no
// room. Call the limited action right after it:
//
//	if err := ratelimit.Take(ctx, shopify, shop, 1); err != nil {
//		return err
//	}
//	order, err := workflow.Do(ctx, "order", getOrder, id)
//
// A held run waits without spending a try or holding a worker. Its result is
// saved, so a pass that replays it takes nothing again. It snoozes at most 100
// times (the workflow package's limit per call) and never past the call's
// retry window, then fails: size the bucket so a call never queues that long.
// A store error is a failed try, under the flow's retry policy. A cost outside
// 0..Capacity can never fit: Take returns a Permanent error wrapping
// workflow.ErrMisuse and makes no call. The bucket leaks by the Limit's clock
// (WithClock), so give it the host's clock.
func Take(ctx workflow.Ctx, l *Limit, key string, cost float64) error {
	if err := l.checkCost(cost); err != nil {
		return err
	}
	_, err := workflow.Do(ctx, takeID, take{l}, takeIn{Key: key, Cost: cost})
	return err
}

// checkCost refuses a cost the bucket can never hold.
func (l *Limit) checkCost(cost float64) error {
	if !(cost >= 0 && cost <= l.spec.Capacity) || math.IsNaN(cost) {
		return workflow.Permanent(fmt.Errorf("%w: ratelimit: cost %v is outside 0..%v", workflow.ErrMisuse, cost, l.spec.Capacity))
	}
	return nil
}
