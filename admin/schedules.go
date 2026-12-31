package admin

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
)

// Schedule is a schedule as the admin shows it.
type Schedule struct {
	Flow          string         `json:"flow"`                    // the flow each tick starts
	Name          string         `json:"name"`                    // unique in its flow
	Expr          string         `json:"expr"`                    // when it fires: a cron expression, or an interval
	Zone          string         `json:"zone"`                    // the time zone Expr is read in
	Misfire       string         `json:"misfire"`                 // what becomes of missed ticks: "fire-once", "skip" or "fire-all"
	Window        string         `json:"window,omitempty"`        // how old a missed tick may be, "1h0m0s"; "" is any age
	SkipIfRunning bool           `json:"skipIfRunning,omitempty"` // a tick starts nothing while the last run goes on
	Jitter        string         `json:"jitter,omitempty"`        // each run starts up to this much later
	Revision      int            `json:"revision"`                // which declaration in code this is; a higher one replaces it
	Next          time.Time      `json:"next,omitzero"`           // when it fires next
	Paused        bool           `json:"paused,omitempty"`        // it does not fire until ResumeSchedule
	LastTick      time.Time      `json:"lastTick,omitzero"`       // the last time it fired for
	LastRun       workflow.RunID `json:"lastRun,omitempty"`       // the run that tick started
}

// misfireNames are the misfire policies' names.
var misfireNames = map[workflow.MisfirePolicy]string{workflow.FireOnce: "fire-once", workflow.Skip: "skip", workflow.FireAll: "fire-all"}

func scheduleOf(r backend.ScheduleRow) Schedule {
	s := Schedule{Flow: r.Def.Flow, Name: r.Def.Name, Expr: r.Def.Spec.Expr, Zone: "UTC", Misfire: misfireNames[r.Def.Misfire],
		SkipIfRunning: r.Def.SkipIfRunning, Revision: r.Def.Revision, Next: r.Next, Paused: r.Paused, LastTick: r.LastTick, LastRun: r.LastRun}
	if r.Def.Spec.Loc != nil {
		s.Zone = r.Def.Spec.Loc.String()
	}
	if r.Def.Window > 0 {
		s.Window = r.Def.Window.String()
	}
	if r.Def.Jitter > 0 {
		s.Jitter = r.Def.Jitter.String()
	}
	return s
}

// Schedules lists every schedule. When some cannot be read it returns the others,
// and a *backend.DamagedSchedulesError that names them. Such a schedule can still be
// paused and deleted.
func (a *Admin) Schedules(ctx context.Context) ([]Schedule, error) {
	if err := a.need(OpSchedules); err != nil {
		return nil, err
	}
	rows, err := a.eng.Schedules(ctx)
	if damaged := (*backend.DamagedSchedulesError)(nil); err != nil && !errors.As(err, &damaged) {
		return nil, err
	}
	out := make([]Schedule, 0, len(rows))
	for _, r := range rows {
		out = append(out, scheduleOf(r))
	}
	return out, err
}

// Schedule reads one schedule.
func (a *Admin) Schedule(ctx context.Context, flow, name string) (Schedule, error) {
	all, err := a.Schedules(ctx)
	for _, s := range all {
		if s.Flow == flow && s.Name == name {
			return s, nil
		}
	}
	if err != nil { // it may be one that cannot be read
		return Schedule{}, err
	}
	return Schedule{}, fmt.Errorf("%w: schedule %s of flow %s", workflow.ErrNotFound, name, flow)
}

// PauseSchedule stops a schedule's ticks until ResumeSchedule. Pausing twice is
// no error; a schedule that does not exist is workflow.ErrNotFound.
func (a *Admin) PauseSchedule(ctx context.Context, flow, name string) error {
	if err := a.need(OpSchedules); err != nil {
		return err
	}
	return a.eng.PauseSchedule(ctx, flow, name)
}

// ResumeSchedule lets a paused schedule tick again. Its misfire policy says
// what becomes of the ticks it missed. Its errors are those of PauseSchedule.
func (a *Admin) ResumeSchedule(ctx context.Context, flow, name string) error {
	if err := a.need(OpSchedules); err != nil {
		return err
	}
	return a.eng.ResumeSchedule(ctx, flow, name)
}

// TriggerSchedule starts a tick of a schedule now; its next fire time does
// not move.
func (a *Admin) TriggerSchedule(ctx context.Context, flow, name string) (workflow.RunRef, error) {
	if err := a.need(OpSchedules); err != nil {
		return workflow.RunRef{}, err
	}
	return a.eng.TriggerSchedule(ctx, flow, name)
}

// DeleteSchedule removes a schedule; the runs it started are left alone. A
// schedule that code declares is written again when its worker starts.
func (a *Admin) DeleteSchedule(ctx context.Context, flow, name string) error {
	if err := a.need(OpSchedules); err != nil {
		return err
	}
	return a.eng.DeleteSchedule(ctx, flow, name)
}
