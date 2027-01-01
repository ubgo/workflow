package backend

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// VersionCount is how many runs of a flow that have not ended are pinned to one
// version.
type VersionCount struct {
	Flow    string // the name of the flow
	Pin     int    // the version
	Runs    int    // all of them, failed and changed ones included
	Failed  int    // of Runs: failed, waiting for a person
	Changed int    // of Runs: changed, so their code does not fit and a person must act
	Served  bool   // a worker that counts as live serves the version
	// OldestDue is since when its oldest due run is due; zero: none is due. A run whose
	// worker died is due since the end of its lease.
	OldestDue time.Time
}

// ForWorkers is how many of the runs need a worker: all but the failed and
// changed ones, which wait for a person.
func (c VersionCount) ForWorkers() int { return c.Runs - c.Failed - c.Changed }

// Mover is the interface of CapMove: pinning a run to another version.
type Mover interface {
	// Move pins a run that has not ended to another version, whose body then
	// runs its next pass. The caller checks that the version is served. A run
	// that waits for a full limit may be claimed again, since the new code may
	// name other keys. It returns ErrRunEnded for a done or cancelled run, and
	// ErrNotFound when there is none.
	Move(ctx context.Context, id workflow.RunID, version int) error
}

// MoveFilter selects the runs MoveMatching moves.
type MoveFilter struct {
	Flow string // the name of the flow; it is needed
	Pin  int    // the version they are pinned to now
	// NoRecords: only runs that fit every version (Fits).
	NoRecords bool
}

// Fits reports whether the filter takes run st, which must not have ended. With NoRecords
// it takes only a run that never saved a call, in an earlier attempt or generation either,
// and that no worker has: a pass that is under way will save the calls of its own version.
func (f MoveFilter) Fits(st *journal.RunState) bool {
	return st.Flow == f.Flow && st.Pin == f.Pin && !st.Status.Ended() &&
		!(f.NoRecords && (st.Status == journal.RunRunning || len(st.Calls) > 0 || len(st.Past) > 0))
}

// BulkMover is the interface of CapMoveMatching: Move for many runs.
type BulkMover interface {
	// MoveMatching pins up to n runs that match f and have not ended to another
	// version, each as Mover.Move does, and returns how many. A *DamagedError beside
	// the number names the runs it could not read, which stay as they are. A large n
	// must not keep the workers from renewing their leases: a store that locks the runs
	// it moves does so in parts, and an error after the first part comes with the
	// number of the runs moved so far. With
	// f.NoRecords an answer of 0 says that no run fits now: one that was running may
	// park with nothing saved.
	MoveMatching(ctx context.Context, f MoveFilter, version, n int) (int, error)
}

// VersionMode says who sets the current version of a flow. Backends save it, so
// its values never change.
type VersionMode string

const (
	ModeFleet VersionMode = "fleet" // the workers: the highest version that every live one serves
	ModeSet   VersionMode = "set"   // an operator, with versions.SetCurrent and versions.Ramp
)

// FlowVersionOp reads the version setting of a flow, or changes it.
type FlowVersionOp struct {
	Flow    string      // the name of the flow
	Change  bool        // false: only read, and ignore the fields below
	Rev     int64       // the FlowVersions.Rev the change is based on
	Mode    VersionMode // who sets the current version from now on
	Current int         // the current version, for ModeSet
	Ramp    int         // the version of a ramp; 0: none
	RampPct int         // the share of new runs that get it, 0 to 100
	By      string      // who makes the change, for the log
	Reason  string      // why, for the log
}

// FlowVersions is the version setting of a flow.
type FlowVersions struct {
	Flow    string          // the name of the flow
	Mode    VersionMode     // who sets the current version
	Current int             // the version of new runs that name none; 0: none yet
	Ramp    int             // the version some of them get instead; 0: no ramp
	RampPct int             // the share of new runs that get it, 0 to 100
	Rev     int64           // it grows with each change
	Nodes   []NodeInfo      // the live workers that serve the flow
	Log     []VersionChange // the last 100 changes, the oldest first
}

// VersionChange is one change in the log of a flow's versions.
type VersionChange struct {
	At      time.Time // by the backend's clock
	By      string    // who made it; "fleet": the workers did, under ModeFleet
	Reason  string    // what they gave as the reason; "": nothing
	Current int       // the current version after it
	Ramp    int       // the version of the ramp after it; 0: none
	RampPct int       // its share of new runs after it, 0 to 100
}

// FlowVersioner is the interface of CapFlowVersions: the version that new runs
// of a flow get when they name none.
type FlowVersioner interface {
	// FlowVersion reads the setting of a flow, or changes it when op.Change is
	// set. A change is saved only when the setting is still at op.Rev; else it
	// returns ErrLeaseLost and changes nothing. With ModeSet the current version
	// becomes op.Current. With ModeFleet it becomes the highest version that
	// every live worker serves, and stays as it is when no worker is live or
	// they share none. Each change is added to the log. A read of a flow that
	// was never served is no error and saves nothing.
	FlowVersion(ctx context.Context, op FlowVersionOp) (FlowVersions, error)
}
