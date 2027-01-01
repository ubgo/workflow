package journal

import (
	"context"
	"strconv"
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
	// ErrLeaseLost, as it does, with ErrWithdrawn, when a record takes a signal the
	// run no longer has. A record keeps the Seq of its first save.
	Put(ctx context.Context, run RunID, lease Lease, recs ...Record) error

	// Reset starts the next attempt of the run from one call, in one write
	// that also ends the operator lease it runs under (see ResetRequest). An
	// error means nothing changed: ErrRunEnded says that the run was cancelled,
	// which no reset undoes, and ErrPlanChanged that a plan made now, in this same write,
	// has another mark than req.Seen. It answers the status changes it committed.
	Reset(ctx context.Context, run RunID, lease Lease, req ResetRequest) ([]Change, error)

	// Deliver keeps a signal (Record.ID its name, Output its payload) and, in
	// the same write, wakes the run: a waiting run becomes due, a running one
	// is due again when it parks. A delivery id the run already has keeps
	// nothing and returns nil. A run that ended refuses it with ErrRunEnded, but
	// for the library's own signals, which go to its history. An answer to one wait
	// (its delivery id is an AnswerID) is refused with ErrNotWaiting when the run does
	// not wait there now. It needs no lease: anyone may send. It answers the status changes it committed.
	Deliver(ctx context.Context, run RunID, sig Record) ([]Change, error)

	// Input reads one record's saved input (the run page, undo, the message
	// of a mismatch).
	Input(ctx context.Context, run RunID, key string) ([]byte, error)
}

// LeaseJudge is what a Journal may be too, on a host whose leases end. A pass
// asks it last before the flow's body begins and before each action runs, since
// what came before (a snapshot, a codec, a save) may have taken long and the
// host's own timer need not have had its turn yet.
type LeaseJudge interface {
	// JudgeLease reports whether the pass still has its lease by the host's
	// clock. When it does not, JudgeLease cancels the pass's ctx first.
	JudgeLease() (held bool)
}

// Snapshot is what a pass reads: the current records and kept signals in
// Seq order, and the decline counts by request or child identity.
type Snapshot struct {
	Records  []Record       // of the current attempt, and the kept signals of the current generation
	Declines map[string]int // by identity (Record.Request, SpawnItem.Identity, BodyKey), how often it was declined: WithDecline
}

// Lease is the right to write a run's journal. Its token changes every time
// the run is taken; a write under an older one gets ErrLeaseLost.
type Lease struct {
	// Token is a number as text. It is a secret of the host: who knows it can
	// write the run.
	Token string
}

// After reports whether l was given after o, two leases of one run: the token
// counts up each time the run is taken. Any lease a store gave is after the
// empty one, and none is after itself.
func (l Lease) After(o Lease) bool {
	mine, _ := strconv.ParseInt(l.Token, 10, 64)
	other, _ := strconv.ParseInt(o.Token, 10, 64)
	return mine > other
}

// The reset points that name no call.
const (
	// FromStart is the start of the current generation: none of its calls stay. The
	// generations before it, which ended with ContinueAsNew, stay as they are.
	FromStart = "~start"
	// FromBody is the only point of a plain job.
	FromBody = "~body"
)

// ResetRequest starts the next attempt of a run from one call. Every record
// created before the call stays; every record at or after it moves to the
// history of the attempt that made it, and its call runs again under the key
// it had, or under a new one after a definite decline.
//
// A child that still runs is asked to stop, and what it does until then is in no plan.
// When it starts again itself, an effect with no key that it made meanwhile is made a
// second time, and nobody is asked, with a Seen or without. So look at
// ResetPlan.StillRunning first, also in a program that resets with nobody looking: when it
// is not 0, cancel those children, or wait until they end, and plan again.
type ResetRequest struct {
	// From is the key of the call to start again from ("charge#0"),
	// FromStart, or FromBody for a plain job. For a failed run, View.ResetPoints says
	// which to take. A run that gave something back only goes forward:
	// workflow.Compensating says what to do when one of several was not given back.
	From string
	// NextKey names calls at or after From (or FromBody) whose requests get a new
	// key, as after a definite decline; on a Call or Spawn, the child becomes a
	// new one. A call that only an earlier attempt made can be named too, and
	// means the request that the newest of them made. One item of a Spawn is
	// "payouts#0/9f3a#2": the hash as the plan prints it, or the whole one. A Spawn
	// takes along the items that earlier attempts gave to others of its id and that no
	// call of the current one has: the plan names each.
	// A no to the new request says nothing of what the replaced key did.
	// On a Call or Spawn it is a yes to all that the replaced child did until the reset is
	// made. With Seen, that is what the plan showed.
	NextKey []string
	// Seen is the Mark of the plan that somebody looked at. The reset is made only while a
	// plan of the same request would still be that one, and otherwise returns
	// ErrPlanChanged and changes nothing. "" is not checked, for a program that resets with
	// nobody looking. Then a child may charge between the plan and the reset, and that
	// charge is made a second time without a question: with NextKey, and when its action
	// sends no key. A child that still runs changes the mark with each try of a call: cancel
	// it, or wait until it ends, and plan again. The mark says nothing of what such a child
	// does after the reset until it has stopped: with NextKey the call asks about that, and
	// when the same child starts again, what it did with no key is made a second time.
	Seen string
	// KeepDone keeps, for every Call or Spawn made again, each unchanged child
	// that ended done: its result is used again and nothing of it runs. It is for
	// a group of which some failed: 97 of 100 payouts went out, and the reset is
	// to start the other three. Without it the 97 run again too, each from its
	// start. A child with another input is another child, and runs.
	//
	// It holds at every depth: a child that starts again keeps its own done children too.
	// But that child itself starts from its start, and sleeps its whole sleep again.
	KeepDone bool
	// DropSignals leaves the signals that waits at or after From took taken
	// in the old attempt. Without it they are kept again, in the order the
	// store first kept them.
	// A signal that no wait took yet stays kept either way: with DropSignals a new wait
	// with SinceReached passes over it, and a plain Wait takes it.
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
