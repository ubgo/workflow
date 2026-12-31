package backend

import (
	"time"

	"github.com/ubgo/workflow/journal"
)

// ClaimRequest names what a worker can run.
type ClaimRequest struct {
	Node string // the worker's node id
	// Manual makes a flow row this claim creates start in manual mode
	// (ManualVersions); a row that exists keeps its mode.
	Manual bool
	Flows  map[string]ServedFlow // by flow name
	Max    int                   // 0: only record the node
	Lease  time.Duration         // the new leases end at Now()+Lease
	Holds  []string              // journal.NeedCodec, NeedSeal and NeedHash values
	// LiveWithin is how recent a node's claim or renewal must be to count as
	// live (fleet mode, Versions).
	LiveWithin time.Duration
	Queues     []string // the queues to claim from; none: every one. Set only on a backend with CapQueue
}

// ServedFlow is what a worker serves of one flow: its bodies.
type ServedFlow struct {
	Versions []ServedVersion
	// Since is when the worker started, by the backend's clock: it orders
	// builds, so the defaults a version keeps on the flow row are those of
	// the worker that started last, never replaced by an older one's.
	Since time.Time
}

// ServedVersion is one body of a flow and its defaults, kept on the flow row
// per version (a Ref start reads the current version's).
type ServedVersion struct {
	Version      int
	UpgradeFrom  int // 0: none
	ContinueFrom int // 0: none
	Queue        string
	Priority     int
	Timeout      time.Duration
	SkipWhenFull bool
	// Accepts are the names of the signals the body accepts, sorted: empty when
	// it accepts none, and nil when that is not known, as from a worker of a
	// release that did not say. A backend keeps the two apart.
	Accepts []string
}

// Body is the version of the body in f that runs a run pinned to pin, and
// false when none does: the same version first, else the lowest version that
// upgrades from pin.
func (f ServedFlow) Body(pin int) (int, bool) {
	best, ok := 0, false
	for _, v := range f.Versions {
		if v.Version == pin {
			return pin, true
		}
		if journal.Takes(pin, v.Version, v.UpgradeFrom) && (!ok || v.Version < best) {
			best, ok = v.Version, true
		}
	}
	return best, ok
}

// Claimed is a run a worker now holds.
type Claimed struct {
	Row   RunRow
	Lease journal.Lease
	Body  int           // the version of the body that runs this pass
	Begun journal.Begun // what the pass is told about its run
	// NoLimits: the run names no limit key, the library's own included, and
	// holds no other run's wake, so an Admission without keys would change
	// nothing. The engine then asks for none, which saves a plain run a write.
	// A backend that does not say leaves it false.
	NoLimits bool
}
