// Package undo takes back what a run did: it gives back the money, frees the
// seat, cancels the label.
//
// It is for a run that has stopped (done, failed, changed or cancelled) and that should
// not have happened, such as an order for the wrong day or a wrong import. A flow
// that notices a problem while it still runs gives things back itself, with
// workflow.Compensating.
//
// # How to use it
//
// Give an action two more methods, CanUndo and Undo (see [Undoer]). Then pass
// those actions to [Run], with the store and the id of the run:
//
//	charge, _ := undo.Undoable(Charge{})
//	res, err := undo.Run(ctx, store, "order-42", []undo.Action{charge})
//
// Run calls the Undo of every Do that finished, newest first. That includes the
// calls of child runs, and those made before the run was reset. [Plan] says what
// Run would do and changes nothing.
//
// Each effect is undone by a small run of its own. So after a crash or a failed
// undo, call Run again with the same arguments: what is saved as undone is not undone a
// second time. An Undo that was cut off, or that failed, is called again under the same
// workflow.CallKey: send it, so that the provider gives the money back once.
//
// # What it cannot undo
//
// Only a Do has an action, so only a Do can be undone. Run passes over each
// workflow.Run and names it in Result.Passed. Read that list. It refuses one of which a
// refund may have worked, or not, and names that refund.
//
// Give an action whose effect stays, such as a mail, an Undo that returns nil: it says
// that you thought of it. Otherwise each of its calls has to be named in [Skip].
//
// Run passes over what the flow gave back itself with workflow.Compensating, and names
// it in Result.GivenBack. The link means all of it, so a refund of a part has none: see the
// two ways below. It means the charge that the refund is linked to, and none that workflow.NextKey
// had replaced before: Run gives that one back. When the refund went by a reference that both
// have, ask the provider whether the older one is back too, and name it in [Skip] if so.
//
// A give-back without that link, such as one for the work of a Spawn's children, is work
// like any other to it. There are two ways to deal with it:
//
//   - The flow does it as a rule, such as half of the rent for a late cancel. Then let the
//     Undo of the refund return nil, and let the Undo of the charge ask the provider what
//     is left of the charge and give that back. It holds for every run, and nobody names
//     anything.
//   - It happened in one run, or the Undo of the charge always gives back the full sum.
//     Then name both with [Skip], the refund and the charge, and give back by hand what is
//     still missing. With the refund alone, Run gives the same back a second time.
//
// # What goes wrong
//
//   - [ErrNotCovered]: a call has no undo action in the list, or nobody knows
//     whether it happened, or its history is no longer kept. Nothing was undone.
//     The error is a [NotCoveredError], and its Keys are the names of those calls.
//     Pass the action, or deal with the call by hand and name it with [Skip].
//     "~body" is work that a flow did outside any saved call. A flow that lives longer
//     than the engine.Retention cannot be undone whole, since its oldest generations are
//     gone ("g1"). If you must be able to give all of it back, keep a list of your own of
//     what it charged.
//   - [ErrNotStopped]: the run, or one below or above it, is still at work, or one of
//     them went on while it was undone. Wait until they have stopped, or ask again later.
//     A run stops before its children do when it waited for one no longer, so wait for
//     the children too, or call [Run] again on this error.
//   - workflow.ErrMisuse, which matches ErrNotStopped too, so ask for that first: it was
//     a dry run, two actions have one name, or a name in [Skip] is none that the run has.
//     It is also the answer for a run that a compensation made, or that
//     is under one: what gives back is never undone. And for a child run of which a
//     run above it may have given something back: undo the topmost run.
//   - [ErrNotOpened]: the codec could not open a payload now, since its key service does not
//     answer, or this host lacks the key. Nothing was undone. Call [Run] again later, or
//     where the key is held, and give nothing back by hand. Only when the key is gone for
//     good deal with the calls by hand, and name them with [Skip].
//   - Any other error is from the store, or the error of an Undo that failed.
//     Result.Undone lists what was undone before it. Run stops there, so what comes after it
//     waits. When that provider stays down, name its effects in [Skip] to go on with the
//     others, and call Run again without the Skip later: what is undone is passed by. Until
//     then what you skipped still stands, and Result.Skipped names it. Older things are given
//     back before a newer one then, so do it only where that order does not matter.
//
// # Before you undo
//
// First let the run learn what happened, then cancel it if it could go on, then undo:
//
//   - It has not stopped: let it finish, or end it by a signal that the flow waits for.
//     Cancel it only when you cannot wait. A paying call that is between two tries is
//     then never asked again, so nobody knows whether it paid, and Run refuses it until
//     you have asked the provider and named it in [Skip].
//   - It failed or changed: when nobody knows what became of a call whose action is
//     workflow.Keyed, reset the run from that call, so that it asks again under its old
//     key. Do it only while the provider knows that key, often a day: later it does the work
//     again, and Run gives back one of the two. An action that sends no key may do its work twice: ask the provider, and
//     name the call in [Skip]. A resume does not ask: a
//     failure is saved like a result. If the calls after it must not be made, do not
//     reset: ask the provider, and name the call in [Skip]. Then cancel the run, unless
//     it is done by now.
//
// A page that shows the plan first calls [Plan] before the cancel, and gives its mark to Run
// with [Seen]: the cancel of a run that failed or changed is no change of the plan.
//
// # An error says "may still stand"
//
// A run that was refused after it did other work ends its error with "may still stand:
// charge#0 (undo.Plan says what does)". All that stood, or may have, when the run stopped
// is on that list: three things by name, the others as a number. What an action that is
// ReadOnly or NoEffect did is never on it, and an error that is not permanent and has no
// list says nothing of what stands. The error does not learn of a later refund, so a thing
// on the list may be back. So first ask, then pay or give back: let the topmost run stop,
// since one above may still give things back itself and [Plan] returns ErrNotStopped until
// then. Call Plan for that run, read its answer also beside [ErrNotCovered] and
// [ErrNotOpened], and find the thing in it:
//
//   - In Effects, not Undone: Plan knows of no give-back that ended. With Began one may
//     have worked. Call [Run], and never give it back by hand: only Run asks again under the
//     same key. To keep it and finish the work, reset the run. That is refused when an undo
//     of it began.
//   - In Effects, with Stuck: Run stops there, and Stuck says what to do.
//   - In Effects and Undone, or in GivenBack: it is back. Do nothing, but where GivenBack has a
//     Doubt: then it may be back twice, so ask the provider.
//   - In NotCovered: nobody knows, or no action of the list can undo it. Its Why says what
//     to do: mostly ask the provider, settle it by hand, and name it in [Skip].
//   - In Passed: the work of a workflow.Run. Look yourself.
//   - In none of them: nothing of it stands. Look first for its other names: a payment that
//     two attempts asked for under one key may be there as a1/charge#0, by the older one, and a
//     Call is there only with what its child did, as pay#0/charge#0. What you gave to Skip is in
//     Skipped. An empty answer beside an error says nothing.
//
// With any other error the answer is empty, which never means that nothing is left. What
// you settle by hand neither the error nor Plan learns of: write it down.
//
// # After an undo
//
// Before Run gives anything back it marks the run, and every run above it
// (journal.UndoMark). A resume is then refused, and so is a reset that would keep a call
// that was given back, or ask for it under its old key: a provider answers that with the
// payment it refunded since. A reset that names each such call in NextKey makes it anew.
// The mark is there from the start, also when Run then fails: so call Run again until it
// ends well, before you start a new run or reset. A store of your own that does not know
// journal.BeginRequest.Undone gets ErrMisuse, and nothing is undone.
//
// The calls of the run stay as they are: its error and its page in package admin go on to
// show the charge as done. The page and journal.Standings say that an undo began, and not
// what came of it. Ask [Plan] before you give anything back by hand.
//
// # Encrypted payloads and limits
//
// Run gets a store, not an engine, so it does not know the engine's codec. Give it
// journal.WithCodec(store, c), with the c of engine.Codec.
//
// The undos run in the call of Run and take no place of a limit (Flow.LimitBy). To count
// them, call Run in an action of a flow that has the limit. The action is
// workflow.Keyed, since a second Run undoes nothing twice, and it returns the error as it
// is, never as Permanent. Give that action a Retry of an hour, not of weeks: when Run needs a
// person, it says so at each try, and nobody hears of it before the last:
//
//	func (giveBack) Keyed() bool { return true }
//	func (g giveBack) Run(ctx context.Context, run workflow.RunID) (undo.Result, error) {
//		return undo.Run(ctx, g.store, run, g.actions)
//	}
package undo
