package backend

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Limit is how many runs may use a limit key at once: MaxRuns(n), or NoLimit.
// The zero Limit says nothing and is not valid.
type Limit struct {
	n     int
	none  bool
	valid bool
}

// MaxRuns lets n runs use the key at once; 0 lets none in. A negative n gives a
// Limit that is not valid, which Engine.SetLimit refuses.
func MaxRuns(n int) Limit { return Limit{n: n, valid: n >= 0} }

// NoLimit lets every run in.
var NoLimit = Limit{none: true, valid: true}

// N returns the number of runs, and false when there is no limit.
func (l Limit) N() (n int, capped bool) { return l.n, !l.none }

// Valid reports whether the Limit may be used. The zero Limit and a negative
// number may not.
func (l Limit) Valid() bool { return l.valid }

// Admission asks a backend to let one claimed run in under its limit keys. The
// engine makes it after the claim, under the run's lease, since the keys come from
// the run's code and input.
type Admission struct {
	Run   workflow.RunID // the claimed run
	Lease journal.Lease  // of the claim
	// Pin is the version the claim handed out (RunRow.Pin), whose body named Keys. 0:
	// not compared.
	Pin int
	// Keys are the keys LimitBy names for the run now. A key the library keeps
	// for itself (ReservedLimit), such as the slot of a schedule with
	// SkipIfRunning, is not in it: the backend knows it from NewRun.Limits and
	// adds it to every Admission of the run. No key is in it twice, and none is empty.
	Keys []journal.LimitKey
	// Max has the answers of engine.MaxOf, by key. They are saved before the
	// backend looks for room. For a key that is not in it, the maximum that
	// SetLimit or an earlier answer saved counts. When there is none, the
	// LimitKey.Max of this run counts and is saved, in place of the one an earlier
	// run brought: so a release that changes the number in LimitBy changes the
	// limit.
	Max map[string]Limit
	// Outside is how many slots of a key something else uses (engine.HeldOutside).
	Outside map[string]int
	// RecheckAt is when Claim may hand out a refused run again although no slot of
	// the full key was given back and SetLimit changed nothing. Zero: only then.
	// The engine sets it when room may appear that the backend cannot see: from
	// MaxOf or from HeldOutside. It holds for the runs set aside with the run too.
	RecheckAt time.Time
	// Timeout is how long a run of this flow may take in all, 0 for no end. Claim
	// hands out a refused run again when its own time is over, also at a full key,
	// so that the engine can end it. Each run counts from its own
	// RunState.TimeoutFrom, those set aside with this one too (AskAgainAt).
	Timeout time.Duration
}

// AskAgainAt is when Claim may hand out a run that this admission lets wait, though
// its key is still full: at RecheckAt, or earlier when the run's own Timeout is over
// by then. timeoutFrom is that run's RunState.TimeoutFrom. Zero: never.
func (a Admission) AskAgainAt(timeoutFrom time.Time) time.Time {
	if a.Timeout <= 0 {
		return a.RecheckAt
	}
	end := timeoutFrom.Add(a.Timeout)
	if a.RecheckAt.IsZero() || end.Before(a.RecheckAt) {
		return end
	}
	return a.RecheckAt
}

// How the backends of this module give a free slot of a key to the runs that wait for
// it. Package sqlstore does it in SQL (offers.go, admit.go) and package memory in Go
// (limits.go, limitwait.go). Change both, and add a case to the group "limits" of
// engine/backendtest, which compares them.
//
//  1. A run refused at a full key waits for that one, the first full key in the order
//     it names them. No claim takes it before it is offered a slot or the time
//     of Admission.AskAgainAt has come.
//  2. The runs one worker can claim alike (queue, needs, flow and version) are a part.
//     In each part the first waiters are offered the free slots: by priority, then due
//     time. So waiters that no worker serves hide no other.
//  3. A part gets one offer for each free slot, less its runs that were claimed for one
//     and whose admission is still to come.
//  4. An offer ends with the answer of the admission, with a claim that ends without
//     one, and with a move to another version. The next waiter has it then.
//  5. The due runs beside a refused one, in its part and of its priority, are set aside:
//     they wait for the key too, without an admission of their own, each until its own
//     Timeout is over at the latest. Left alone are those
//     that do not name the key, hold a slot, wait for another key, or whose saved keys
//     are of another version or generation than the run is.
//  6. A refused run keeps the slots it holds, unless a run that holds the full key is
//     refused and waits itself: then it gives back all, so no circle of waiters closes.
//  7. An admission for a version that the run has left takes no slot and lets the run
//     wait for no key.
//  8. A start with SkipWhenFull is judged by the maximum of SetLimit when there is one.
//     Else by its own, LimitKey.Max, which is saved with the run it makes, as an
//     admission does. An answer of engine.MaxOf counts as it was last given, but never
//     refuses a start when no run of the key is queued, running or holding a slot: only
//     the admission of a run asks again.

// Limiter is the interface of CapLimits: how many runs may use a key at once.
type Limiter interface {
	// SetLimit saves how many runs may use a key. It counts from the next Admit
	// on, and runs that wait for the key are looked at again. A run that uses a
	// slot keeps it. The Limit is valid.
	SetLimit(ctx context.Context, key string, l Limit) error
	// Admit takes a slot of each key in a for a claimed run, all or none, in one
	// write under its lease, and returns true. A slot the run has already is
	// kept.
	//
	// When a key is full it returns false. Then the same write gives back the
	// slots of keys the run no longer names, and gives the run back to the
	// queue: its lease ends, no crash is counted, and Claim passes over it until
	// a slot of the full key may be free (Admission.RecheckAt). The engine does
	// nothing more with that run. The changes are those of this write: a refused
	// run that somebody asked to cancel ends here.
	//
	// A run that was moved to another version since its claim is given back in the same
	// way, also when no key is full. But it waits for no key, and the keys saved for it
	// stay as they were: those in a are of the body it left.
	//
	// It returns ErrLeaseLost when the lease is not the current one.
	Admit(ctx context.Context, a Admission) (bool, []journal.Change, error)
	// Holding returns how many runs name a key and are queued, running, or
	// waiting with its slot, and how many may use it. A run that gave its slot
	// back while it waits, and a failed or changed run, do not count. max is not
	// valid when nothing is saved for the key yet. The numbers are for a person
	// who looks: whether a start is let in, only Create decides.
	Holding(ctx context.Context, key string) (n int, max Limit, err error)
	// Holders lists up to n of the runs that use a slot of a key now, by run id,
	// and returns how many there are in all.
	Holders(ctx context.Context, key string, n int) ([]RunRow, int, error)
	// Waiters lists the keys that runs wait for, up to n of them, by the first
	// run that waits for each (its RunRow.FullKey is the key). The order of the
	// keys is the backend's own; the list begins after the key `after`, or at
	// the first for "". A worker asks every few minutes, so the read must not go
	// over all runs that wait.
	Waiters(ctx context.Context, after string, n int) ([]RunRow, error)
}
