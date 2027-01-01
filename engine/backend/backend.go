package backend

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Backend stores runs and hands them out to workers. It is all that a new
// storage technology has to implement: 15 methods, the 5 of journal.Journal and
// 10 for runs. An app never calls it; it gives one to engine.New. Everything
// else a backend may be able to do is an optional ability, an interface of its
// own (Lister, Mover, Limiter, Scheduler and others), so that a new ability
// breaks no backend. The rules of a run's life are in the engine and in package
// journal. The suite in engine/backendtest proves that a backend keeps this contract.
//
// A backend shares no memory with its caller: it copies what it is given before
// it returns, and what it returns belongs to the caller.
//
// Every write under a lease (Put, Reset, Settle, Renew, Limiter.Admit) returns
// ErrLeaseLost and changes nothing when the lease is not the run's current one.
// The lease of a pass is current until another holder takes the run, even after
// its time is up. The lease of an operator is current only until its time is up
// by the backend's clock.
type Backend interface {
	journal.Journal // 5: Snapshot, Put, Reset, Deliver, Input

	// Now returns the time of the backend's own clock: now() in SQL. The ends of
	// leases and the times runs are due are compared with it and never with the
	// clock of a worker.
	Now(ctx context.Context) (time.Time, error)

	// Create inserts runs, all of them or none. The runs of one call are one
	// transaction: when one of them is refused, the call returns its error and
	// no Created, nothing of the others is saved, and their keys are free. This holds
	// for up to 500 runs in one call, and the engine sends no more. A backend may write
	// more children of one Spawn than that in several transactions, in their order.
	// After an error the first of them may exist then, and the same call again finds
	// them by their keys and makes the rest.
	//
	// When the flow and key of a run already name one, no second run is made.
	// For a key of the app (NewRun.LibraryKey is false) Create returns the run
	// that is there (Created.Existing) when its start input is the same, and
	// journal.ErrKeyConflict when it is not. A run holds its key until it is
	// done or cancelled; a done one also while an operator holds a lease on it;
	// and with KeepKey until a prune forgets it. A key the library made (LibraryKey: a child, a
	// derived start, a tick of a schedule) says itself what the run is, so its
	// input is not compared, and it stays after the run ended: a Create repeated
	// after a crash returns the run it made before and never makes it twice.
	// When the run of a kept key was pruned, Create makes nothing and returns it
	// as Created.Pruned with the final status it had. For a key of the app it
	// still compares the input, by the fingerprint saved with the key.
	//
	// A NewRun with a Parent whose key names a child that exists starts that
	// child again, for a parent that was reset: in the same write the child
	// begins its next attempt from its start, at the place the NewRun gives it.
	// It gives back the limit slots its old attempt held.
	// With KeepDone a child that is done is not started again; its result is
	// delivered to the parent's new call. A child that is still running is
	// returned as running and is left alone (Created.Status); the parent's call
	// then waits.
	//
	// A NewRun with Version 0 gets the flow's current version, read in the same
	// write. Nothing ever replaces the start input of a run.
	Create(ctx context.Context, runs ...NewRun) ([]Created, error)

	// Claim gives a worker up to Max runs that are due, each with a new lease
	// that ends at Now()+Lease. It takes only runs of the served flows whose
	// version the worker has a body for (journal.Takes) and whose keys it holds
	// (Needs and Opens), by priority and then by due time. It never takes a run
	// that is not due or that an operator holds; when an operator's lease ends
	// by itself, the run is as it was before. The version a run is pinned to
	// stays; Claimed.Body says which body runs the pass. For a run that was
	// running when its lease ended, it counts one more crash on each call that
	// was left running.
	//
	// Claim also saves the worker and the versions it serves with each flow, at
	// most once per quarter of LiveWithin. With Max 0 it does this and hands out
	// nothing.
	//
	// First of all, each Claim, also one with Max 0, ends runs whose worker died
	// after somebody asked to cancel them: they become cancelled without running
	// any code, as Cancel would end them now. It does so for every flow,
	// version, queue and key, and for paused ones too, since the right worker
	// may never come back and a parent may wait for the end. They are not
	// returned as Claimed and do not count against Max. A backend may limit how
	// many it ends in one call.
	//
	// The changes it returns are those of the runs it ended this way, and what
	// their end changed in other runs.
	//
	// No run, no change and no error say that it looked and found nothing due that it
	// may take. A claim that did not come to the due runs, such as on a slow database,
	// returns an error: Engine.Idle takes an empty answer for the end of the work.
	Claim(ctx context.Context, req ClaimRequest) ([]Claimed, []journal.Change, error)

	// Versions counts the runs that have not ended by flow and pinned version,
	// in one read. Failed and changed runs count, since they can be resumed. For
	// each version it says whether a worker that counts as live serves it, and
	// when its oldest due run was due.
	Versions(ctx context.Context) ([]VersionCount, error)

	// Renew makes the lease of a pass end at Now()+d and reports whether
	// somebody asked to cancel the run. It returns ErrLeaseLost when another
	// holder has the run. The same write counts as a sign of life of the worker
	// that claimed the run.
	Renew(ctx context.Context, run workflow.RunID, lease journal.Lease, d time.Duration) (cancel bool, err error)

	// AcquireForOperator takes a lease on a run that no pass runs (queued,
	// waiting, failed, changed, or done), so that an operator can change it and
	// no worker can at the same time. Journal.Reset does the change and ends the
	// lease in one write; every other change ends with a Settle under the lease.
	//
	// It returns ErrLeaseLost for a run that is running or that another operator
	// holds, ErrRunEnded for a cancelled one, and ErrExists for a done run whose
	// key belongs to another run now: one that has not ended, or one that was
	// started with KeepKey.
	//
	// While the operator holds a done run, that run holds its key again, so a
	// start with the key finds it and makes no second run. The lease ends by
	// itself after journal.OperatorLease. Then the key is free again, workers may take
	// the run when it is due, and late writes of the operator are refused.
	AcquireForOperator(ctx context.Context, run workflow.RunID) (journal.Lease, error)

	// Settle saves how a pass ended and ends its lease. The run becomes done,
	// failed, changed or cancelled; or queued again at a later time (the next
	// try of a plain job); or waiting; or it begins its next generation
	// (Continue); or it is given back (Abandon), due now or at DueAt, with no
	// crash counted.
	//
	// What else belongs to the same write:
	//
	//	- For a Continue the backend fills in Target and ContinueFrom from the
	//	  flow's row: the current or the ramp version, and the oldest version
	//	  that every live worker serving it accepts (ContinueFrom).
	//	- A run that would wait is due now instead when a signal or a child's
	//	  end came during the pass.
	//	- The end of a child is delivered to its parent.
	//	- A run that somebody asked to cancel during the pass becomes cancelled,
	//	  unless it is done.
	//	- A run that ends, fails or is changed gives back its limit slots, and
	//	  so does every other run this write stops, such as the children of a
	//	  cancelled parent. A run that waits gives back the slots whose limit
	//	  has ReleaseWhileWaiting.
	//
	// It returns ErrLeaseLost, and changes nothing, when the lease is not the
	// current one. Else it returns every run whose status changed. For this run
	// that is the status it really got, which may differ from the one asked for.
	Settle(ctx context.Context, lease journal.Lease, s journal.Settlement) ([]journal.Change, error)

	// Get reads the row of a run, by its id, or by flow and key: the run that
	// holds the key now, or the run of a kept key. When the key is free, it is the
	// newest run that had it. It returns ErrNotFound when there is none. When the run of a kept key was pruned, the row has only the
	// id, flow, key, InputFP and the final status.
	Get(ctx context.Context, ref workflow.RunRef) (RunRow, error)

	// Resume makes a failed or changed run due again, with everything it saved
	// kept. A plain job is refused with ErrMisuse. For a failed child whose
	// parent has not used the failure yet, the same write takes the failure
	// back; after the parent used it, Resume returns ErrMisuse. When a changed
	// child had made its parent changed, the parent becomes due in the same
	// write too. A run made due again holds no limit slot until its next Admit.
	// It returns the runs whose status changed.
	Resume(ctx context.Context, id workflow.RunID) ([]journal.Change, error)

	// Cancel ends a queued, waiting, failed or changed run at once: it is
	// cancelled, and its key is free unless it is kept. A running run only gets
	// a request: its status, lease and key stay until its pass has stopped and
	// settles, or until its lease ends and the next Claim ends it. Asking again
	// is no error. For a run that is done or cancelled it returns ErrRunEnded.
	//
	// It returns this run only when this call ended it, and every other run
	// whose status that changed.
	Cancel(ctx context.Context, id workflow.RunID) ([]journal.Change, error)
}
