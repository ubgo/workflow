package workflow

import (
	"fmt"
	"time"

	"github.com/ubgo/workflow/cron"
)

// ScheduleDef is a schedule as data: nothing in it is a Go function, so its
// row holds all of it and any worker in any process fires it with the same
// input. Register it with a worker, or put it at run time through an engine.
type ScheduleDef struct {
	Flow   string    // the name of the flow it starts
	Name   string    // unique per flow
	Spec   cron.Spec // when it ticks, and in which time zone
	Input  []byte    // the canonical JSON of every tick's input
	Writer string    // the flow version and Go type that built Input

	Misfire       MisfirePolicy // what happens to the ticks nobody fired in time
	Window        time.Duration // how old a missed tick may be; 0: any age
	SkipIfRunning bool          // no run while that of an earlier tick has not ended
	Jitter        time.Duration // a tick's run starts up to this much later
	Revision      int           // a worker writes the schedule only over a lower one

	bad error
}

// Err is the mistake Schedule found, or nil: a bad name or expression, or an
// input that does not encode. A host refuses the schedule.
func (d ScheduleDef) Err() error { return d.bad }

// TickKey is the run key of the tick at t, one form on every worker, so a tick
// fired twice starts one run.
func (d ScheduleDef) TickKey(t time.Time) string { return scheduleKey(d.Name, t) }

// Slot is the limit key that SkipIfRunning holds. It names the flow, since
// limit keys are shared by every flow.
func (d ScheduleDef) Slot() string { return scheduleSlot(d.Flow, d.Name) }

// ScheduleOption is an option of Schedule.
type ScheduleOption interface{ scheduleOpt(*ScheduleDef) }

type scheduleFunc func(*ScheduleDef)

func (f scheduleFunc) scheduleOpt(d *ScheduleDef) { f(d) }

// MisfirePolicy says what happens to the ticks nobody fired in time.
type MisfirePolicy int

const (
	FireOnce MisfirePolicy = iota // one run for all of them: the default
	Skip                          // none
	FireAll                       // one run each
)

// Misfire sets what happens to ticks missed within the last window; 0 is no
// bound.
func Misfire(p MisfirePolicy, window time.Duration) ScheduleOption {
	return scheduleFunc(func(d *ScheduleDef) { d.Misfire, d.Window = p, max(window, 0) })
}

// SkipIfRunning skips a tick while the run of an earlier one has not ended.
func SkipIfRunning() ScheduleOption {
	return scheduleFunc(func(d *ScheduleDef) { d.SkipIfRunning = true })
}

// Jitter starts each tick's run up to j later, so many schedules on the same
// minute do not all start at once. The tick itself, and its key, do not move.
func Jitter(j time.Duration) ScheduleOption {
	return scheduleFunc(func(d *ScheduleDef) { d.Jitter = max(j, 0) })
}

// Revision orders what code writes for one schedule: a worker writes the row
// only when its revision is higher. Raise it with every change to a schedule
// declared in code, so an old worker that restarts never brings an old one
// back.
func Revision(n int) ScheduleOption {
	return scheduleFunc(func(d *ScheduleDef) { d.Revision = n })
}

// Schedule starts a run of fl at every tick of spec, with one input. The body
// reads the tick's planned time from Info(ctx).Tick, never from the clock. It is
// in UTC: for the day in the schedule's zone, use Tick.In(zone).
func Schedule[In, Out any](fl Flow[In, Out], name string, spec cron.Spec, in In, opts ...ScheduleOption) ScheduleDef {
	d := ScheduleDef{Flow: fl.Name(), Name: name, Spec: spec, Writer: writerOf[In](fl.Name(), fl.Version())}
	for _, o := range opts {
		o.scheduleOpt(&d)
	}
	d.bad = fl.Err()
	if d.bad == nil {
		d.bad = validID("schedule name", name)
	}
	if d.bad == nil {
		if _, err := cron.Parse(spec.Expr); err != nil {
			d.bad = fmt.Errorf("%w: schedule %s: %w", ErrMisuse, name, err)
		}
	}
	if d.bad == nil {
		d.Input, d.bad = canonical(in)
	}
	return d
}
