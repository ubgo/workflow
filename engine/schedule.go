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

// Schedule gives the worker schedules made with workflow.Schedule. Call it
// before Start, which saves them. After you change a schedule in code, raise its
// Revision: a higher one replaces what is saved, a lower one changes nothing, so
// an old deploy cannot undo a new one. Start returns ErrMisuse for a changed
// schedule under the same Revision.
//
// Schedule returns ErrMisuse after Start and for one declared twice,
// ErrUnsupported when the backend has no schedules (backend.CapSchedules), and
// the error of a schedule that workflow.Schedule refused.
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

// PutSchedule changes a schedule by hand, such as from an admin page: its times,
// input and options. The change stays when a worker with the same code starts
// again, until code with a higher Revision replaces it. A schedule that does not
// exist is made. It returns the error of a schedule that workflow.Schedule
// refused, and ErrUnsupported when the backend has no schedules
// (backend.CapSchedules).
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

// Schedules lists every schedule with its next time, its last tick and whether
// it is paused. It returns ErrUnsupported when the backend has no schedules
// (backend.CapSchedules).
func (e *Engine) Schedules(ctx context.Context) ([]backend.ScheduleRow, error) {
	sc, err := e.scheduler()
	if err != nil {
		return nil, err
	}
	return sc.ListSchedules(ctx)
}

// PauseSchedule stops a schedule until ResumeSchedule. Runs it started continue.
// It stays paused when the workers start again. Pausing twice is no error. It
// returns ErrNotFound for a schedule that does not exist, and ErrUnsupported
// when the backend has no schedules (backend.CapSchedules).
func (e *Engine) PauseSchedule(ctx context.Context, flow, name string) error {
	return e.setSchedulePaused(ctx, flow, name, true)
}

// ResumeSchedule lets a paused schedule start runs again. Its misfire policy
// says what becomes of the times it missed while it was paused. Its errors are
// those of PauseSchedule.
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

// DeleteSchedule removes a schedule. Runs it started continue. A worker whose
// code still declares it makes it again at its next start, so take it out of the
// code too. Its errors are those of PauseSchedule.
func (e *Engine) DeleteSchedule(ctx context.Context, flow, name string) error {
	sc, err := e.scheduler()
	if err != nil {
		return err
	}
	return sc.DeleteSchedule(ctx, flow, name)
}

// TriggerSchedule starts a run of a schedule now, also when it is paused, and
// returns its ref. Its next time stays as it was. It returns ErrNotFound for a
// schedule that does not exist, ErrSkipped when it has SkipIfRunning and an
// earlier run has not ended, ErrExists when another call started a run at the
// same instant, the error of a start interceptor that refused it, and
// ErrUnsupported when the backend has no schedules (backend.CapSchedules).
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
