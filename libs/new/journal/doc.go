// Package journal is what lies between a flow and the place where it runs: the
// saved history of a run, and the interfaces of a store that keeps it.
//
// Who writes flows rarely needs it. Who runs them meets it in four places:
//
//   - [WithCodec] gives a store for RunInline another codec, for example one
//     that encrypts (package codec).
//   - [View] is a whole run as a store shows it: its status, its calls and what
//     each one returned.
//   - [PlanReset] says what a reset would do again before you make it.
//     [ResetRequest] is what a reset is asked.
//   - [Observer], [Hooks] and [Features] are what a host tells about its runs
//     and about itself.
//
// # Writing a store
//
// The short way is a [Table]: two small interfaces that load and save whole
// runs, in a map, a file or a row. [NewStore] puts all the rules on top of it,
// such as which records a reset moves and which signal a wait takes, and the
// result is an [InlineStore] for workflow.RunInline. An error of Table.Update
// must leave nothing saved, not even half.
//
// Prove a store with JournalSuite and FlowSuite of package journaltest. The
// storage of an engine needs more than this: see package engine/backend.
//
// # What a store answers
//
// A write under an old [Lease] gets [ErrLeaseLost] and saves nothing: another
// worker has the run by now. An unknown run is [ErrNotFound], the same id with
// another input is [ErrKeyConflict], and a request that can never be right is
// [ErrMisuse]. A run that gave something back, such as a refund, refuses a reset
// that would do or forget that again: the error is a *[ForwardError], which says
// how to go on. The root package has most of these errors under the same
// names.
//
// # Words
//
// The words its names and comments use:
//
//   - generation: the part of a run between two ContinueAsNew, from 1, with an
//     instance id of its own.
//   - attempt: the part of a run between two resets, from 1. It counts on over the generations.
//   - stretch: what one attempt did in one generation.
//   - effect: what a call changed outside the run, or may have changed.
//   - compensation: a call that undoes the effect of an earlier call.
//   - decline: a definite no to a request. Made again, the request gets a new key.
//   - identity: the key of a request or a child without the count of its
//     declines, the same in every attempt.
//   - request: what a call asks for with one id and one input. Record.Request is its identity.
//   - item: one child of a Spawn, named by the hash of its input and a count.
//   - standing: an effect that is done or may be, with what is known of it:
//     given back, or reached again since.
package journal
