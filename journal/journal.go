package journal

import (
	"context"
	"time"
)

// Journal keeps the records of runs: in memory, in files, or as part of an
// engine's backend.
type Journal interface {
	// Snapshot returns, in one read, every record of the run's current
	// attempt without inputs, every kept signal of the current generation,
	// and the decline counts. Old attempts are read apart (View).
	Snapshot(ctx context.Context, run RunID) (Snapshot, error)

	// Put creates or replaces records by Key, all or none, while lease is the
	// run's current lease; otherwise it saves nothing and returns
	// ErrLeaseLost. A record keeps the Seq of its first save.
	Put(ctx context.Context, run RunID, lease Lease, recs ...Record) error

	// Reset starts the next attempt of the run from one call, in one write
	// that also ends the operator lease it runs under (see ResetRequest). An
	// error means nothing changed. It answers the status changes it committed.
	Reset(ctx context.Context, run RunID, lease Lease, req ResetRequest) ([]Change, error)

	// Deliver keeps a signal (Record.ID its name, Output its payload) and, in
	// the same write, wakes the run: a waiting run becomes due, a running one
	// is due again when it parks. A delivery id the run already has keeps
	// nothing and returns nil. It needs no lease: anyone may send. It answers
	// the status changes it committed.
	Deliver(ctx context.Context, run RunID, sig Record) ([]Change, error)

	// Input reads one record's saved input (the run page, undo, the message
	// of a mismatch).
	Input(ctx context.Context, run RunID, key string) ([]byte, error)
}

// Snapshot is what a pass reads: the current records and kept signals in
// Seq order, and the decline counts by request or child identity.
type Snapshot struct {
	Records  []Record
	Declines map[string]int
}

// Lease is the right to write a run's journal. Its token changes every time
// the run is taken.
type Lease struct{ Token string }

// The reset points that name no call.
const (
	FromStart = "~start" // the whole run: nothing stays
	FromBody  = "~body"  // a plain job, its only point
)

// ResetRequest starts the next attempt of a run from one call. Every record
// created before the call stays; every record at or after it moves to the
// history of the attempt that made it, and its call runs again under the key
// it had, or under a new one after a definite decline.
type ResetRequest struct {
	// From is the key of the call to start again from ("charge#0"),
	// FromStart, or FromBody for a plain job.
	From string
	// NextKey names calls at or after From (or FromBody) whose requests get a
	// new key, as after a definite decline; on a Call or Spawn, the child
	// becomes a new one. One item of a Spawn is "payouts#0/9f3a#2": the hash
	// as the plan prints it, or the whole one.
	NextKey []string
	// KeepDone keeps, for every Call or Spawn made again, each unchanged
	// child that ended done.
	KeepDone bool
	// KeepCompensated names effects an operator settled outside: each keeps
	// its key, or its place, although a compensation undid it or may have.
	// Without it the reset starts from the earliest kept effect that a finished
	// compensation undid, an undone effect that runs again gets a new key, and
	// one that may have been undone refuses the reset with ErrMisuse.
	//
	// "charge#0" is an effect of the run. "pay#0" is that call, and each effect
	// of its child that may have been undone; one that was undone for sure is
	// kept only by its own name, "pay#0/charge#0". An item of a Spawn is named
	// as in NextKey, alone or with an effect after it. In a child that continued
	// as new a name says the generation, counted from 1: "pay#0/g1/charge#0".
	// A name that fits calls of several generations is ErrMisuse, and so are one
	// that names no such effect, a Run of this run at or after the reset point,
	// which has a new key in every attempt, and an empty list that is not nil.
	KeepCompensated []string
	// DropSignals leaves the signals that waits at or after From took taken
	// in the old attempt. Without it they are kept again, in the order the
	// store first kept them.
	DropSignals bool
	// Now is the host's clock, as in a Begin; zero: the store's own.
	Now time.Time
	// Inline marks a reset by RunInline, whose passes end with their process: a
	// child the reset stops that still reads as running has a dead worker, and
	// ends at once.
	Inline bool
}

// InlineStore is what RunInline needs: a journal that also owns its runs.
type InlineStore interface {
	Journal
	RunLock
	// View reads a whole run, its history included. ErrNotFound when the
	// store has no such run.
	View(ctx context.Context, run RunID) (View, error)
}
