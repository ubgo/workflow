package backend

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Limit is a cap a MaxOf function answers: MaxRuns(n), MaxRuns(0) or NoLimit.
type Limit struct {
	n     int
	none  bool
	valid bool
}

// MaxRuns admits n runs; 0 admits none. A negative n is not a valid Limit.
func MaxRuns(n int) Limit { return Limit{n: n, valid: n >= 0} }

// NoLimit admits every run.
var NoLimit = Limit{none: true, valid: true}

// N is the cap and whether there is one.
func (l Limit) N() (n int, capped bool) { return l.n, !l.none }

// Valid reports whether the Limit may be used.
func (l Limit) Valid() bool { return l.valid }

// Admission asks a backend to admit one claimed run under its limit keys.
// The engine computes Keys under the run's lease, after the claim, from the
// body that serves its pin and its generation's input: a claim
// and an Admit are two writes, and a refused Admit gives the run back with no
// try counted. Keys the library reserved (starting with "~", a schedule's
// SkipIfRunning slot) are not in Keys: the backend keeps them from
// NewRun.Limits and admits them with every Admission of the run.
type Admission struct {
	Run   workflow.RunID
	Lease journal.Lease
	Keys  []journal.LimitKey
	// Max is the cap read for a key this claim (engine.MaxOf), written to the
	// key's row before room is checked. A key not in it keeps the cap that
	// SetLimit or an earlier answer stored; else it takes its LimitKey.Max,
	// the LimitBy maximum, which replaces the one an earlier admission wrote:
	// a release that changes the maximum changes the cap, up or down.
	Max map[string]Limit
	// Outside counts holders outside this engine per key (HeldOutside).
	Outside map[string]int
	// RecheckAt: a refused run is passed over by the claim until a slot of
	// the full key is given back, the key's stored cap changes (SetLimit), or
	// RecheckAt passes. The engine sets it to now plus the give-back delay
	// when a MaxOf answers for one of the keys, whose answer is read only at
	// an admission; zero otherwise.
	RecheckAt time.Time
}

// Limiter is the optional ability CapLimits names.
type Limiter interface {
	// SetLimit stores a key's cap: MaxRuns(0) runs none, NoLimit every run.
	SetLimit(ctx context.Context, key string, l Limit) error
	// Admit takes a slot of each key for the claimed run, all or none, in one
	// write under its lease. A run that already holds a key's slot keeps it.
	// When a key is full it takes none, gives back the slots the run holds
	// for keys it no longer names, and in the same write gives the run back
	// queued (its lease ends, no try counted) and passes over it at claim
	// until a slot of that key is given back; false. The engine settles
	// nothing after a false.
	// It answers the status changes of that write: a refused run that was
	// asked to cancel ends there.
	Admit(ctx context.Context, a Admission) (bool, []journal.Change, error)
	// Holding counts the runs that name a key and are queued or running, or wait
	// with its slot: a run that gave the slot back while it waits, and failed
	// and changed runs, hold nothing. max is the key's stored cap, or the zero
	// Limit (not Valid) when none is stored yet. It is a reading for an
	// operator; a start is judged by Create alone.
	Holding(ctx context.Context, key string) (n int, max Limit, err error)
	// Holders lists up to n runs that hold a slot of the key now, by run id, and
	// counts all of them.
	Holders(ctx context.Context, key string, n int) ([]RunRow, int, error)
	// Waiters gives, for up to n keys that runs wait for, the first of those
	// runs (RunRow.FullKey is its key). The keys come in an order of the
	// backend's own, from the one after `after`; "" starts at the first. A
	// worker asks it at each housekeeping round, so its cost goes by the keys and
	// not by the runs that wait.
	Waiters(ctx context.Context, after string, n int) ([]RunRow, error)
}

// PauseTarget names a queue or a flow.
type PauseTarget struct {
	Queue string
	Flow  string
}

// Pauser is the optional ability CapPause names.
type Pauser interface {
	SetPaused(ctx context.Context, t PauseTarget, paused bool) error
	Paused(ctx context.Context) ([]PauseTarget, error)
}
