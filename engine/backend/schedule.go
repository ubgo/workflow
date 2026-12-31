package backend

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
)

// ScheduleRow is a schedule as the backend saves it.
type ScheduleRow struct {
	Def      workflow.ScheduleDef // the flow, the times, the input and the options
	Hash     string               // of the declaration in code that wrote it; "": an operator made it
	Next     time.Time            // when it is due next; zero: never
	Paused   bool                 // it starts nothing for now
	LastTick time.Time            // the last tick that was due; zero: none yet
	LastRun  workflow.RunID       // the run of that tick; "": it started none
}

// Scheduler is the interface of CapSchedules: it saves schedules and says which
// are due. The engine works out the times and starts the runs.
type Scheduler interface {
	// PutSchedule saves a schedule from code, when byOperator is false. A higher
	// Revision than the saved one replaces it, and a lower one changes nothing.
	// The same Revision with another Hash is ErrMisuse: somebody changed the code
	// and forgot to raise it.
	//
	// With byOperator it changes the times, input and options, and never the
	// Revision or the Hash. A schedule that does not exist is made at Revision 0
	// with no Hash; code that declares the name later replaces it, also at
	// Revision 0.
	//
	// A schedule that is due at the time of the write keeps its Next, so that a
	// tick missed during a deploy still follows the misfire policy.
	PutSchedule(ctx context.Context, row ScheduleRow, byOperator bool) error
	// DeleteSchedule removes a schedule. It returns ErrNotFound when there is none.
	DeleteSchedule(ctx context.Context, flow, name string) error
	// ListSchedules returns every schedule, paused ones too.
	ListSchedules(ctx context.Context) ([]ScheduleRow, error)
	// FireDue returns up to n schedules that are due by the backend's clock and
	// not paused. It changes nothing: Advance does.
	FireDue(ctx context.Context, n int) ([]ScheduleRow, error)
	// Advance moves the Next of a schedule from prev to next and saves the tick
	// and its run; a zero tick keeps the last one. It returns false and changes
	// nothing when Next is not prev any more, since another worker was first, or
	// when the schedule is gone.
	Advance(ctx context.Context, flow, name string, prev, next time.Time, tick time.Time, run workflow.RunID) (bool, error)
	// SetSchedulePaused pauses a schedule (paused true) or ends the pause. Next
	// stays as it is. It returns ErrNotFound when there is no such schedule.
	SetSchedulePaused(ctx context.Context, flow, name string, paused bool) error
}
