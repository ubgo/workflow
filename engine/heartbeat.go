package engine

import (
	"context"
	"log/slog"
	"time"

	"github.com/ubgo/workflow/engine/backend"
)

// beat records in a backend that lists nodes (CapNodes) that this worker runs
// and what it serves, after a claim of the loop and at most once per quarter of
// LiveWithin. A failure is logged and tried again when the next is due. It never
// stops a worker, and Idle does not count it as a failed step.
func (w *Worker) beat(ctx context.Context) {
	nk, err := backend.As[backend.NodeKeeper](w.e.be, backend.CapNodes)
	if err != nil {
		return
	}
	now := w.e.opt.clock.Now()
	if !w.beaten.IsZero() && now.Sub(w.beaten) < w.opt.liveWithin/4 {
		return
	}
	w.beaten = now
	n := backend.NodeInfo{Node: w.node, Bodies: map[string][]backend.ServedVersion{}}
	for name, f := range w.served() {
		n.Bodies[name] = f.Versions
	}
	err = w.e.backend(ctx, "Heartbeat", func(ctx context.Context) error { return nk.Heartbeat(ctx, n) })
	if err != nil && ctx.Err() == nil {
		w.e.logf(slog.LevelWarn, "heartbeat failed", "node", w.node, "err", err)
	}
}

// leaveWithin bounds how long a clean stop waits for a backend that is down.
const leaveWithin = 5 * time.Second

// leave takes a worker that stopped cleanly, its passes ended, off the
// backend's list, so it holds no flow's version back. When
// that fails its time leaves the window by itself.
func (w *Worker) leave(ctx context.Context) {
	nk, err := backend.As[backend.NodeKeeper](w.e.be, backend.CapNodes)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), leaveWithin)
	defer cancel()
	err = w.e.backend(ctx, "Leave", func(ctx context.Context) error { return nk.Leave(ctx, w.node) })
	if err != nil {
		w.e.logf(slog.LevelWarn, "a stopped worker stays listed until its last sign of life is old", "node", w.node, "err", err)
	}
}
