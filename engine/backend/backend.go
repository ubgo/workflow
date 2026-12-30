package backend

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Backend stores and claims runs; every rule of a run's life lives in the
// engine and the pass. It is the whole interface a new storage
// technology implements: 15 methods, the 5 of the journal plus 10 for runs.
// Everything else a backend may do is an optional ability (Lister, Mover,
// Limiter, Scheduler, ...): an interface of its own that the engine finds by a
// type assertion, so it can be added later without breaking any backend. The
// backend conformance suite (engine/backendtest) defines the behaviour.
//
// A backend shares no memory with its caller: what it is given it copies
// before it returns, and what it answers is the caller's to keep and change.
//
// Every write under a lease (Put, Reset, Settle, Renew, Limiter.Admit) is
// refused with ErrLeaseLost, and changes nothing, unless the lease is the
// run's current one. A pass's lease is current until another holder takes the
// run; an operator's only until its time is up by the backend's clock, though
// nobody took the run since.
type Backend interface {
	journal.Journal // 5: Snapshot, Put, Reset, Deliver, Input

	// Now is the backend's own clock: now() in SQL. Lease ends and due times
	// are compared against it, never a node's clock.
	Now(ctx context.Context) (time.Time, error)

	// Create inserts runs, all of them or none: the runs of one call are one
	// transaction, so when one of them is refused the call returns its error
	// and no Created, nothing of the others is kept, and their keys are free.
	//
	// A (flow, key) that names a run is returned as it is (Created.Existing)
	// when the key is the author's and the run's start input matches, and as
	// journal.ErrKeyConflict when it does not. A run holds its key until it is
	// done or cancelled, a done one also while an operator's lease on it is
	// live, and for good under KeepKey. A key the library made
	// (NewRun.LibraryKey: a child, a derived start, a schedule tick) holds its
	// own identity, so Create compares no input for it, and keeps it after its
	// run ends: a Create repeated after a crash returns the run it made, even
	// one that has ended, and never makes it twice. A kept key whose run was
	// pruned is returned as pruned with its kept final status, and nothing is
	// created; an author's key still compares the start input, by the
	// fingerprint kept with the key, so a repeat is told apart from another
	// request (ErrKeyConflict).
	//
	// A NewRun with a Parent whose key names a child that exists is the
	// child's start again for its parent's call made after the parent's
	// reset: in the same write the child begins its next attempt from its
	// start, at the place the NewRun gives it (journal 4.7). With KeepDone a
	// child that ended done is not started again: its saved end is delivered
	// to the new record. A child still running is returned as running and is
	// not taken over (Created.Status says so); the parent's call parks.
	//
	// Version 0 pins the run to the flow row's current version, read in the
	// same write (a Ref start or a schedule tick). Nothing ever replaces the
	// start input of a run.
	Create(ctx context.Context, runs ...NewRun) ([]Created, error)

	// Claim takes up to Max due runs of the served flows whose pinned version
	// the worker has a body for (journal.Takes), and gives each a new lease
	// valid until Now()+Lease. It never rewrites the pin: Claimed.Body says
	// which body runs the pass. It takes only runs whose RunRow.KeyHash is in
	// Holds as "hash:<id>" and every value of whose RunRow.NeedsKey is in Holds,
	// and never a run that is not due, or that an operator holds: when an
	// operator's lease ends by itself the run is as it was, its due time
	// included. It takes them by priority, then due time. A run found running
	// with an ended lease counts a reclaim on each record it left running. The
	// claim records the node and the versions it serves on the flow row (at most
	// once per quarter of LiveWithin); Max 0 hands out nothing.
	//
	// First, every claim, Max 0 included, ends the runs it finds running with an
	// ended lease and a cancel request: they settle cancelled without a body, as
	// Cancel would end them now. Nothing about the worker or the run is asked
	// for it, neither flow, version, queue, key nor pause, since no such worker
	// may ever come back and a parent may wait for the end. They are not
	// returned and do not count against Max. A backend may bound how many it
	// ends in one claim.
	//
	// It answers the runs it ended itself, a run whose worker died before it
	// saw its cancel request, and what their end changed.
	Claim(ctx context.Context, req ClaimRequest) ([]Claimed, []journal.Change, error)

	// Versions counts live runs (not done, not cancelled; failed and changed
	// count, since they can be resumed) per flow and pinned version, in one
	// grouped read, with whether a node live within the request's window
	// serves that version and the due time of its oldest due run.
	Versions(ctx context.Context) ([]VersionCount, error)

	// Renew extends one pass's lease to Now()+d and reports whether the run
	// has a cancel request; ErrLeaseLost when another holder has it. The same
	// write refreshes the claiming node's time on the flow row.
	Renew(ctx context.Context, run workflow.RunID, lease journal.Lease, d time.Duration) (cancel bool, err error)

	// AcquireForOperator takes a lease on a run that is not running a pass
	// (queued, waiting, failed, changed, or done for a reset), so an operator
	// changes it under a lease like a worker would. Journal.Reset ends the
	// change and the lease in its own write; any other operator change ends
	// with Settle under that lease. A running run is refused with
	// ErrLeaseLost, as is one another operator holds, a cancelled one with
	// ErrRunEnded, and a done run whose key another run holds now (a live one,
	// or one that keeps it for good) with ErrExists; a later run of the key
	// that has ended and let it go is no reason to refuse.
	//
	// The operator holds a done run's key for the reset, so a start of the key
	// meanwhile finds that run and never makes a second one. The lease ends by
	// itself after five minutes: then the key is free again, claims may take
	// the run when it is due, and the operator's late writes are refused.
	AcquireForOperator(ctx context.Context, run workflow.RunID) (journal.Lease, error)

	// Settle ends a pass under its lease: done, failed, changed, cancelled,
	// queued again at a time (a plain job's next try), waiting, a Continue, or
	// Abandon (given back, due now or at the settlement's DueAt, no reclaim
	// counted). A Continue's Target and ContinueFrom are filled by the backend
	// from the flow row in the same write: the current or ramp version, and the
	// ContinueFrom that every live node serving it declares (0 when one declares
	// none). "Waiting" becomes "due now" when the run's wake flag was set during
	// the pass. A child's end is delivered to its parent in the same write
	// (journal 4.7, 4.8). A run asked to cancel while the pass ran settles
	// cancelled unless it finished done. A run that settles failed, changed or
	// ended gives back its limit slots in the same write, and so does every
	// other run that write stops (a parent its changed child stops, a child
	// cancelled with its parent), whichever call stopped it; a run that parks
	// gives back the slots whose limit has ReleaseWhileWaiting. A stale lease
	// changes nothing (ErrLeaseLost).
	//
	// It answers every run whose status the write changed, this one with the
	// status it wrote, which a cancel request, a signal or a changed child
	// may make another than the one asked for.
	Settle(ctx context.Context, lease journal.Lease, s journal.Settlement) ([]journal.Change, error)

	// Get reads a run row, by id, or by flow and key (the run that holds the
	// key now, or the kept key's run). A kept key whose run was pruned reads,
	// by id or by key, as a row with only its id, flow, key, InputFP and kept
	// final status.
	Get(ctx context.Context, ref workflow.RunRef) (RunRow, error)

	// Resume makes a changed or failed run due again as it stands, nothing
	// moved (a plain job is refused with ErrMisuse). Resuming a
	// failed child whose end its parent has not taken withdraws that end in
	// the same write; once the parent took it, ErrMisuse. Resuming a child
	// makes a parent it marked changed due too, in the same write. A run made
	// due again, that parent included, wins its limit slots at its next Admit
	// like any other: it held none while it stood stopped.
	Resume(ctx context.Context, id workflow.RunID) ([]journal.Change, error)

	// Cancel ends a queued, waiting, failed or changed run at once (cancelled;
	// its key is free again unless kept). A running run only gets a cancel
	// request: status, lease and key stay until the pass stops and settles,
	// or its lease ends and the next claim settles it cancelled without the
	// body. A repeated Cancel of a running run that has the request returns
	// nil. A done or cancelled run is refused (ErrRunEnded).
	//
	// The answer holds the run as cancelled only when this call's own write
	// ended it, and every other run that end changed.
	Cancel(ctx context.Context, id workflow.RunID) ([]journal.Change, error)
}
