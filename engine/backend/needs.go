package backend

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
)

// LackedQuery asks for the runs a caller could not claim for want of a key.
type LackedQuery struct {
	// Holds says what the caller has, as ClaimRequest.Holds and with its rules;
	// nil has nothing.
	Holds  func(need string) bool
	Flows  []string  // only runs of these flows; empty: of every flow
	Before time.Time // only runs due since then or longer; a time that has passed
}

// LackedRuns says of one flow that runs of it are due and need something the
// caller does not have.
type LackedRuns struct {
	Flow      string         // the name of the flow
	Need      string         // what they need, such as "hash:<key id>" (journal.NeedHash)
	Run       workflow.RunID // the one that is due longest
	OldestDue time.Time      // since when
}

// LackedPage is the answer of NeedLister.Lacked.
type LackedPage struct {
	Runs []LackedRuns // one entry for each flow and need, in that order
	// Partial says that it stopped at a bound, so there may be others, and runs
	// of an entry that are due longer than its Run.
	Partial bool
}

// NeedLister is the interface of CapNeeds: finding runs that wait for a worker
// with a key.
type NeedLister interface {
	// Lacked lists the runs that a claim could hand out since q.Before or
	// longer, were it not for a need that q.Holds says no to: one entry for each
	// flow and need, in that order. Of two runs due at the same time it names
	// the one with the lower id. A run with two such needs counts for both.
	//
	// A run that sleeps, waits for a signal or for a slot of a limit, is paused
	// or is held by an operator is not one: no key would start it now.
	//
	// Its cost may grow with the number of different needs, flows, priorities and
	// versions, up to a bound of the backend's own, and never with the number of
	// runs. At the bound it answers what it found, with Partial. It must not hold up
	// a claim, and it ends soon after ctx does.
	Lacked(ctx context.Context, q LackedQuery) (LackedPage, error)
}
