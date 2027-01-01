package backend

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
)

// ScheduleRow is a schedule as the backend saves it.
type ScheduleRow struct {
	Def      workflow.ScheduleDef // the flow, the times, the input and the options
	Hash     string               // of what the code that wrote it declares, without Def.Writer; "": an operator made it
	Next     time.Time            // when it is due next; zero: never
	Paused   bool                 // it starts nothing for now
	LastTick time.Time            // the last tick that was due; zero: none yet
	LastRun  workflow.RunID       // the run of that tick; "": it started none
	// Writes is how many times PutSchedule wrote the row. The backend counts it and
	// reads none from its caller.
	Writes int64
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
	// with no Hash; code that declares the name later replaces it at any Revision,
	// also at 0.
	//
	// A schedule that is due at the time of the write keeps its Next, so that a
	// tick missed during a deploy still follows the misfire policy. Each write raises
	// ScheduleRow.Writes. Paused, LastTick and LastRun of a schedule that is there stay as
	// they are, whoever writes: the row that comes does not know them.
	PutSchedule(ctx context.Context, row ScheduleRow, byOperator bool) error
	// DeleteSchedule removes a schedule. It returns ErrNotFound when there is none.
	DeleteSchedule(ctx context.Context, flow, name string) error
	// ListSchedules returns every schedule, paused ones too. When it cannot read
	// some of them it returns the others, and a *DamagedError.
	ListSchedules(ctx context.Context) ([]ScheduleRow, error)
	// FireDue returns up to n schedules that are due by the backend's clock and
	// not paused, those that are due longest first, then by flow and name. It changes nothing: Advance does. One it cannot read is logged
	// and passed over, and takes the place of no other.
	FireDue(ctx context.Context, n int) ([]ScheduleRow, error)
	// Advance moves the Next of a schedule to next and saves the tick and its run; a
	// zero tick keeps the last one. seen is the row as FireDue returned it. A pause does
	// not stop it: a tick that started before the pause is saved. Advance
	// returns false and changes nothing when the schedule is gone, when its Next is
	// not that of seen any more, since another worker was first, or when its Writes is
	// not: somebody changed the schedule meanwhile, and next was worked out from its
	// old times. It is still due then, and the next FireDue returns it as changed.
	Advance(ctx context.Context, seen ScheduleRow, next, tick time.Time, run workflow.RunID) (bool, error)
	// AsSeen reports whether a schedule may still start the ticks that were worked out
	// from seen, the row as FireDue returned it: it is there and not paused, and its
	// Next and its Writes are those of seen. The engine asks before each tick, since
	// the ticks before it may have taken long. It changes nothing.
	AsSeen(ctx context.Context, seen ScheduleRow) (bool, error)
	// SetSchedulePaused pauses a schedule (paused true) or ends the pause. Next
	// stays as it is. It returns ErrNotFound when there is no such schedule.
	SetSchedulePaused(ctx context.Context, flow, name string, paused bool) error
}
