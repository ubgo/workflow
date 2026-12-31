package backendtest_test

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// The optional abilities of the faulty backend.

func (w *faulty) View(ctx context.Context, id workflow.RunID) (journal.View, error) {
	v, err := w.Backend.View(ctx, id)
	edit(w.on.view, &v)
	return v, err
}

func (w *faulty) Live(ctx context.Context, flow string, pin, n int) ([]workflow.RunID, error) {
	if w.on.live != nil {
		return w.on.live(ctx, flow, pin, n)
	}
	return w.Backend.Live(ctx, flow, pin, n)
}

func (w *faulty) Done(ctx context.Context, flow string, pin, n int) ([]workflow.RunID, error) {
	ids, err := w.Backend.Done(ctx, flow, pin, w.upTo("Done", n))
	if w.on.done != nil {
		w.on.done(ids)
	}
	return ids, err
}

func (w *faulty) Move(ctx context.Context, id workflow.RunID, version int) error {
	if w.on.move != nil {
		return w.on.move(ctx, id, version)
	}
	return w.Backend.Move(ctx, id, version)
}

func (w *faulty) MoveMatching(ctx context.Context, f backend.MoveFilter, version, n int) (int, error) {
	if w.on.moveAll != nil {
		return w.on.moveAll(ctx, f, version, n)
	}
	return w.Backend.MoveMatching(ctx, f, version, n)
}

func (w *faulty) Query(ctx context.Context, q backend.RunQuery) (backend.RunPage, error) {
	edit(w.on.query, &q)
	p, err := w.Backend.Query(ctx, q)
	for i := range p.Runs {
		edit(w.on.row, &p.Runs[i])
	}
	edit(w.on.page, &p)
	return p, err
}

func (w *faulty) CancelMatching(ctx context.Context, q backend.RunQuery) (int, []journal.Change, error) {
	if w.on.cancels != nil {
		return w.on.cancels(ctx, q)
	}
	n, cs, err := w.Backend.CancelMatching(ctx, q)
	cs, err = w.told("CancelMatching", cs, err)
	return n, cs, err
}

func (w *faulty) FlowVersion(ctx context.Context, op backend.FlowVersionOp) (backend.FlowVersions, error) {
	edit(w.on.op, &op)
	v, err := w.Backend.FlowVersion(ctx, op)
	edit(w.on.versions, &v)
	return v, err
}

func (w *faulty) SetPaused(ctx context.Context, t backend.PauseTarget, paused bool) error {
	if w.on.pause != nil {
		return w.on.pause(ctx, t, paused)
	}
	return w.Backend.SetPaused(ctx, t, paused)
}

func (w *faulty) SetLimit(ctx context.Context, key string, l backend.Limit) error {
	if w.on.nothing == "SetLimit" {
		return nil
	}
	return w.Backend.SetLimit(ctx, key, l)
}

func (w *faulty) Admit(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
	edit(w.on.admission, &a)
	if w.on.admit != nil {
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.on.admit(ctx, a)
	}
	ok, cs, err := w.Backend.Admit(ctx, a)
	cs, err = w.told("Admit", cs, err)
	return ok, cs, err
}

func (w *faulty) Holding(ctx context.Context, key string) (int, backend.Limit, error) {
	if w.on.holding != nil {
		return w.on.holding(ctx, key)
	}
	return w.Backend.Holding(ctx, key)
}

func (w *faulty) Holders(ctx context.Context, key string, n int) ([]backend.RunRow, int, error) {
	return w.Backend.Holders(ctx, key, w.upTo("Holders", n))
}

func (w *faulty) Waiters(ctx context.Context, after string, n int) ([]backend.RunRow, error) {
	return w.Backend.Waiters(ctx, after, w.upTo("Waiters", n))
}

func (w *faulty) Prune(ctx context.Context, req backend.PruneRequest) (int, error) {
	if w.on.prune != nil {
		return w.on.prune(ctx, req)
	}
	return w.Backend.Prune(ctx, req)
}

func (w *faulty) PutSchedule(ctx context.Context, row backend.ScheduleRow, byOperator bool) error {
	edit(w.on.schedule, &row)
	if w.on.putSchedule != nil {
		return w.on.putSchedule(ctx, row, byOperator)
	}
	return w.end("PutSchedule", w.Backend.PutSchedule(ctx, row, byOperator))
}

func (w *faulty) DeleteSchedule(ctx context.Context, flow, name string) error {
	if w.on.nothing == "DeleteSchedule" {
		return nil
	}
	return w.Backend.DeleteSchedule(ctx, flow, name)
}

func (w *faulty) SetSchedulePaused(ctx context.Context, flow, name string, paused bool) error {
	if w.on.nothing == "SetSchedulePaused" {
		return nil
	}
	return w.Backend.SetSchedulePaused(ctx, flow, name, paused)
}

func (w *faulty) ListSchedules(ctx context.Context) ([]backend.ScheduleRow, error) {
	return w.rows(w.Backend.ListSchedules(ctx))
}

func (w *faulty) FireDue(ctx context.Context, n int) ([]backend.ScheduleRow, error) {
	if w.on.fire != nil {
		return w.on.fire(ctx, n)
	}
	return w.rows(w.Backend.FireDue(ctx, n))
}

func (w *faulty) rows(rows []backend.ScheduleRow, err error) ([]backend.ScheduleRow, error) {
	for i := range rows {
		edit(w.on.listed, &rows[i])
	}
	return rows, err
}

func (w *faulty) Advance(ctx context.Context, seen backend.ScheduleRow, next, tick time.Time, run workflow.RunID) (bool, error) {
	if w.on.advance != nil {
		return w.on.advance(ctx, seen, next, tick, run)
	}
	return w.Backend.Advance(ctx, seen, next, tick, run)
}

func (w *faulty) AsSeen(ctx context.Context, seen backend.ScheduleRow) (bool, error) {
	if w.on.asSeen != nil {
		return w.on.asSeen(ctx, seen)
	}
	return w.Backend.AsSeen(ctx, seen)
}

func (w *faulty) Heartbeat(ctx context.Context, n backend.NodeInfo) error {
	if w.on.beat != nil {
		return w.on.beat(ctx, n)
	}
	return w.Backend.Heartbeat(ctx, n)
}

func (w *faulty) Nodes(ctx context.Context, within time.Duration) ([]backend.NodeInfo, error) {
	ns, err := w.Backend.Nodes(ctx, within)
	if w.on.nodes != nil {
		ns = w.on.nodes(ns)
	}
	return ns, err
}

func (w *faulty) Lacked(ctx context.Context, q backend.LackedQuery) (backend.LackedPage, error) {
	edit(w.on.lacks, &q)
	p, err := w.Backend.Lacked(ctx, q)
	edit(w.on.lacked, &p)
	return p, err
}

func (w *faulty) Leave(ctx context.Context, node string) error {
	if w.on.leave != nil {
		return w.on.leave(ctx, node)
	}
	return w.Backend.Leave(ctx, node)
}
