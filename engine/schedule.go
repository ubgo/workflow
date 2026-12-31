package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/internal/ticks"
)

// Schedule adds schedules declared in code; Start writes each to the backend
// under its Revision.
func (w *Worker) Schedule(defs ...workflow.ScheduleDef) error {
	if err := w.e.need(backend.CapSchedules); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.state.started {
		return fmt.Errorf("%w: Schedule after Start", workflow.ErrMisuse)
	}
	for _, d := range defs {
		if err := d.Err(); err != nil {
			return err
		}
		if slices.ContainsFunc(w.scheds, func(o workflow.ScheduleDef) bool { return o.Flow == d.Flow && o.Name == d.Name }) {
			return fmt.Errorf("%w: schedule %s of flow %s is declared twice", workflow.ErrMisuse, d.Name, d.Flow)
		}
		w.scheds = append(w.scheds, d)
	}
	return nil
}

// putSchedules writes the worker's schedules: a higher revision replaces the
// row, a lower one writes nothing, an equal one with another declaration
// refuses the start.
func (w *Worker) putSchedules(ctx context.Context) error {
	w.mu.Lock()
	defs := append([]workflow.ScheduleDef(nil), w.scheds...)
	w.mu.Unlock()
	if len(defs) == 0 {
		return nil
	}
	sc, err := w.e.scheduler()
	if err != nil {
		return err
	}
	now, err := w.e.now(ctx)
	if err != nil {
		return err
	}
	for _, d := range defs {
		row, err := ticks.Row(d, now)
		if err != nil {
			return err
		}
		if err := sc.PutSchedule(ctx, row, false); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) scheduler() (backend.Scheduler, error) {
	sc, err := backend.As[backend.Scheduler](e.be, backend.CapSchedules)
	if err != nil {
		return nil, err
	}
	return boundedScheduler{e: e, sc: sc}, nil
}

// PutSchedule is an operator's change of a schedule's spec, input or
// options; it never changes the revision or the hash code wrote, so a worker
// restarted with the same build keeps the operator's values.
func (e *Engine) PutSchedule(ctx context.Context, d workflow.ScheduleDef) error {
	if err := d.Err(); err != nil {
		return err
	}
	sc, err := e.scheduler()
	if err != nil {
		return err
	}
	now, err := e.now(ctx)
	if err != nil {
		return err
	}
	row, err := ticks.Row(d, now)
	if err != nil {
		return err
	}
	return sc.PutSchedule(ctx, row, true)
}

// Schedules lists every schedule.
func (e *Engine) Schedules(ctx context.Context) ([]backend.ScheduleRow, error) {
	sc, err := e.scheduler()
	if err != nil {
		return nil, err
	}
	return sc.ListSchedules(ctx)
}

// PauseSchedule stops a schedule's ticks until ResumeSchedule.
func (e *Engine) PauseSchedule(ctx context.Context, flow, name string) error {
	return e.setSchedulePaused(ctx, flow, name, true)
}

// ResumeSchedule lets a paused schedule fire again. The ticks missed while it
// was paused follow its misfire policy.
func (e *Engine) ResumeSchedule(ctx context.Context, flow, name string) error {
	return e.setSchedulePaused(ctx, flow, name, false)
}

func (e *Engine) setSchedulePaused(ctx context.Context, flow, name string, paused bool) error {
	sc, err := e.scheduler()
	if err != nil {
		return err
	}
	return sc.SetSchedulePaused(ctx, flow, name, paused)
}

// DeleteSchedule removes a schedule; runs it started are left alone.
func (e *Engine) DeleteSchedule(ctx context.Context, flow, name string) error {
	sc, err := e.scheduler()
	if err != nil {
		return err
	}
	return sc.DeleteSchedule(ctx, flow, name)
}

// TriggerSchedule starts a tick of a schedule now, outside its spec, under
// the key of the backend's current time: its next fire time does not move.
func (e *Engine) TriggerSchedule(ctx context.Context, flow, name string) (workflow.RunRef, error) {
	rows, err := e.Schedules(ctx)
	if err != nil {
		return workflow.RunRef{}, err
	}
	now, err := e.now(ctx)
	if err != nil {
		return workflow.RunRef{}, err
	}
	for _, r := range rows {
		if r.Def.Flow == flow && r.Def.Name == name {
			r.Def.Jitter = 0 // now, not somewhere in the spread
			id, existing, err := e.startTick(ctx, r.Def, now)
			var refused *tickRefusal
			if errors.As(err, &refused) {
				err = refused.err // the interceptor's refusal, as a Start returns it
			}
			switch {
			case err == nil && id == "":
				err = fmt.Errorf("%w: schedule %s: an earlier tick still runs", workflow.ErrSkipped, name)
			case err == nil && existing: // a tick at this very instant already started it
				err = fmt.Errorf("%w: schedule %s: run %s already holds the tick at %v", workflow.ErrExists, name, id, now)
			}
			return workflow.RunRef{Flow: flow, ID: id}, err
		}
	}
	return workflow.RunRef{}, fmt.Errorf("%w: schedule %s of flow %s", workflow.ErrNotFound, name, flow)
}
