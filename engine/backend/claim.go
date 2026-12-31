package backend

import (
	"time"

	"github.com/ubgo/workflow/journal"
)

// ClaimRequest says who asks for runs and what it can run.
type ClaimRequest struct {
	Node string // the worker's id
	// Manual applies to a flow the backend sees for the first time: its version
	// mode is ModeSet and not ModeFleet (engine.ManualVersions). A flow it knows
	// keeps its mode.
	Manual bool
	Flows  map[string]ServedFlow // what the worker serves, by the name of the flow
	Max    int                   // how many runs at most; 0: none, only save the worker
	Lease  time.Duration         // how long the new leases last
	// Holds says whether the worker has one thing that a run needs: a codec or a
	// key, as journal.NeedCodec, NeedSeal and NeedHash write them. Claim takes only
	// runs whose every need it has (Needs, Opens). nil: it has none, so only a run
	// that needs nothing is taken.
	//
	// A backend may ask it under a lock or inside a transaction, again when it
	// repeats that, and from several goroutines, but not after Claim returned. So
	// whoever sets it answers fast, without the database or the network, never
	// calls the backend, and gives one answer for a need in one claim.
	Holds func(need string) bool
	// LiveWithin is how old the last sign of life of a worker may be for it to
	// count when a flow's current version is chosen (engine.LiveWithin).
	LiveWithin time.Duration
	// Queues are the queues to take runs from; none: every queue. The engine sets
	// it only for a backend with CapQueue.
	Queues []string
}

// ServedFlow is what a worker serves of one flow.
type ServedFlow struct {
	Versions []ServedVersion // the versions it has a body for, in no fixed order
	// Since is when the worker started, by the backend's clock. When two workers
	// declare the same version with other defaults, those of the one that started
	// last count.
	Since time.Time
}

// ServedVersion is one version of a flow that a worker serves, with the settings
// of its definition. The backend saves them with the flow, since a start by a
// program that has only a Ref does not know them.
type ServedVersion struct {
	Version      int           // the version of its own runs
	UpgradeFrom  int           // it also runs runs of the versions from this one on; 0: none
	ContinueFrom int           // the oldest version whose next generation may move to it; 0: none
	Queue        string        // of a run whose start names none
	Priority     int           // of a run whose start names none
	Timeout      time.Duration // of the whole run; 0: none
	SkipWhenFull bool          // one of its limits has SkipWhenFull
	// Accepts are the names of the signals it accepts, sorted. Empty: none. nil:
	// not known, from a worker of an older release. A backend keeps the two apart.
	Accepts []string
}

// Body says which of the served versions runs a run pinned to version pin: that
// version itself, else the lowest one that upgrades from it. It is false when
// none does.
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

// Claimed is a run that a worker holds now.
type Claimed struct {
	Row   RunRow        // the run as it is after the claim
	Lease journal.Lease // what every write of the pass shows
	Body  int           // the version whose body runs the pass (ServedFlow.Body)
	Begun journal.Begun // what the pass needs to know of the run
	// NoLimits: the run names no limit key, the library's own included, and
	// holds no other run's wake, so an Admission without keys would change
	// nothing. The engine then asks for none, which saves a plain run a write.
	// A backend that does not say leaves it false.
	NoLimits bool
}
