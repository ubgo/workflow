package backend

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
)

// VersionCount is how many live runs of a flow are pinned to one version.
type VersionCount struct {
	Flow      string
	Pin       int
	Runs      int       // the runs that have not ended
	Failed    int       // of Runs: failed, waiting for a person
	Changed   int       // of Runs: stopped by a body that no longer fits, waiting for a person
	Served    bool      // a node live within LiveWithin serves this version
	OldestDue time.Time // the due time of its oldest due run; zero: none due
}

// ForWorkers is how many of the runs are the workers' to go on with, whatever
// their status: all but the failed and changed ones, which wait for a person.
func (c VersionCount) ForWorkers() int { return c.Runs - c.Failed - c.Changed }

// Mover is the optional ability CapMove names: an operator's Move.
type Mover interface {
	// Move pins a run that has not ended to another version: that version's
	// body runs its next pass. A done or cancelled run is ErrRunEnded. A run
	// that waits for a full limit key is claimable again: the new body may
	// name other keys, or none.
	Move(ctx context.Context, id workflow.RunID, version int) error
}

// NodeInfo is one worker process.
type NodeInfo struct {
	Node string
	// Bodies are the bodies it serves, per flow, as the node declared them in
	// its claims (ServedFlow.Versions).
	Bodies map[string][]ServedVersion
	Seen   time.Time
}

// Versions are the versions of a flow the node has a body of, in the order it
// declared them; nil when it serves none.
func (n NodeInfo) Versions(flow string) []int {
	var out []int
	for _, b := range n.Bodies[flow] {
		out = append(out, b.Version)
	}
	return out
}

// NodeKeeper is the optional ability CapNodes names.
type NodeKeeper interface {
	// Heartbeat records that the node lives and what it serves, by the
	// backend's clock (Seen is ignored). It changes nothing of a flow itself:
	// mode and current version move with the next claim, which counts the node.
	// What a claim or a renewal wrote less than a quarter of LiveWithin ago need
	// not be written again.
	Heartbeat(ctx context.Context, n NodeInfo) error
	// Nodes lists the nodes seen within the window, by id, each with the flows
	// it was seen on.
	Nodes(ctx context.Context, within time.Duration) ([]NodeInfo, error)
	// Leave forgets a node that stopped cleanly: from now on it is in no list
	// and holds no flow's version back. An unknown node is no error.
	Leave(ctx context.Context, node string) error
}

// VersionMode says who moves a flow's current version. It is saved in the flow
// row, so the values never change.
type VersionMode string

const (
	ModeFleet VersionMode = "fleet" // the live nodes: the highest version each of them serves
	ModeSet   VersionMode = "set"   // an operator
)

// FlowVersionOp reads a flow row's versions or changes them.
type FlowVersionOp struct {
	Flow    string
	Change  bool  // false: read only
	Rev     int64 // the revision a change expects (compare-and-set)
	Mode    VersionMode
	Current int
	Ramp    int // a ramp version; 0: none
	RampPct int // the share of new runs the ramp takes, 0 to 100
	By      string
	Reason  string // the operator's, kept in the log
}

// FlowVersions is a flow row's version setting and its log.
type FlowVersions struct {
	Flow    string
	Mode    VersionMode
	Current int
	Ramp    int
	RampPct int
	Rev     int64
	Nodes   []NodeInfo
	Log     []VersionChange
}

// VersionChange is one entry of a flow's version log.
type VersionChange struct {
	At      time.Time
	By      string
	Reason  string
	Current int
	Ramp    int
	RampPct int
}

// FlowVersioner is the optional ability CapFlowVersions names.
type FlowVersioner interface {
	// FlowVersion reads a flow's version row or, with Change, writes it when
	// Rev is its revision (else ErrLeaseLost, nothing written) and logs the
	// change with By. ModeSet takes Current as given; ModeFleet makes it the
	// highest version every live node serves, and keeps the current one when
	// no node is live or the live ones share none.
	FlowVersion(ctx context.Context, op FlowVersionOp) (FlowVersions, error)
}

// MoveFilter selects runs of one flow and pin for MoveMatching.
type MoveFilter struct {
	Flow      string
	Pin       int
	NoRecords bool // only runs that saved nothing yet
}

// BulkMover is the optional ability CapMoveMatching names.
type BulkMover interface {
	MoveMatching(ctx context.Context, f MoveFilter, version, n int) (int, error)
}
