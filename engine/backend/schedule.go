package backend

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
)

// ScheduleRow is a schedule as the backend keeps it.
type ScheduleRow struct {
	Def      workflow.ScheduleDef
	Hash     string // of the declaration that last wrote it
	Next     time.Time
	Paused   bool
	LastTick time.Time
	LastRun  workflow.RunID
}

// Scheduler is the optional ability CapSchedules names.
type Scheduler interface {
	// PutSchedule writes a schedule declared by code: under a higher
	// Revision it replaces the row; under a lower one it writes nothing;
	// under an equal one with another hash it is ErrMisuse. byOperator
	// changes spec, input or options and never the revision or the hash; of
	// an unknown name it inserts the row, at revision 0 and with no Hash,
	// which any code that declares the name later replaces, revision 0
	// included. A row whose next fire time is due at
	// the write keeps it, so a tick missed while a deploy was under way still
	// follows the misfire policy.
	PutSchedule(ctx context.Context, row ScheduleRow, byOperator bool) error
	// DeleteSchedule removes a schedule; an unknown one is ErrNotFound.
	DeleteSchedule(ctx context.Context, flow, name string) error
	ListSchedules(ctx context.Context) ([]ScheduleRow, error)
	// FireDue returns schedules due at or before the backend's Now, up to n.
	FireDue(ctx context.Context, n int) ([]ScheduleRow, error)
	// Advance moves a schedule's next fire time from prev to next with a
	// compare-and-set, and keeps the tick and its run on the row (a zero tick
	// keeps the last one): false when another caller moved it first, or the
	// schedule is gone.
	Advance(ctx context.Context, flow, name string, prev, next time.Time, tick time.Time, run workflow.RunID) (bool, error)
	// SetSchedulePaused stops a schedule's ticks (paused true) or lets them go
	// on; an unknown one is ErrNotFound. The next fire time stays as it is.
	SetSchedulePaused(ctx context.Context, flow, name string, paused bool) error
}
