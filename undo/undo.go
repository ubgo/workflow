package undo

import (
	"context"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// Undoer is an optional interface of a workflow.Action that can remove what
// it made. Undo gets the call's input and the result it saved. It must be
// safe to run twice: an undo that crashes or fails after the provider acted
// runs it again. workflow.CallKey(ctx) is the same every time one effect is
// undone again (after a crash, a failure, or with other options), unless the
// undo returned a definite no (workflow.Permanent), so send it to the
// provider as its idempotency key.
type Undoer[In, Out any] interface {
	// CanUndo says whether Undo works: false, for example, when the app has no
	// settings for refunds. Undoable asks it once.
	CanUndo() bool
	// Undo takes back the one effect that Run made of in and that returned out.
	Undo(ctx context.Context, in In, out Out) error
}

// Action is the undo of one action, as Run and Plan take it. Make one with
// Undoable: no other type can be an Action.
type Action interface {
	// Name is the name of the workflow.Action whose calls it undoes.
	Name() string
	undo(ctx context.Context, e effect) error // e is opened
	check(e effect) error                     // whether undo can read the payloads of e, which is opened
}

type undoable[In, Out any] struct {
	name   string
	undoer Undoer[In, Out]
}

func (a undoable[In, Out]) Name() string { return a.name }

func (a undoable[In, Out]) undo(ctx context.Context, e effect) error {
	input, output, err := a.decode(e)
	if err != nil {
		return err
	}
	return a.undoer.Undo(ctx, input, output)
}

func (a undoable[In, Out]) check(e effect) error {
	_, _, err := a.decode(e)
	return err
}

func (a undoable[In, Out]) decode(e effect) (In, Out, error) {
	var input In
	var output Out
	if err := e.decode(journal.PayloadInput, e.Input, &input); err != nil {
		return input, output, err
	}
	err := e.decode(journal.PayloadOutput, e.Output, &output)
	return input, output, err
}

// Undoable makes the undo Action of a, by a's name. It returns false when a
// has no undo (no Undoer, or CanUndo false).
func Undoable[In, Out any](a workflow.Action[In, Out]) (Action, bool) {
	undoer, ok := any(a).(Undoer[In, Out])
	if !ok || !undoer.CanUndo() {
		return nil, false
	}
	return undoable[In, Out]{name: a.Name(), undoer: undoer}, true
}

// Option is an option of Run and Plan, made by Skip or Seen.
type Option interface{ undoOpt(*settings) }

type settings struct {
	skip map[string]bool
	seen string // the mark of the plan that somebody looked at, "" for none
}

type skipOption []string

func (s skipOption) undoOpt(c *settings) {
	for _, k := range s {
		c.skip[k] = true
	}
}

// Skip names effects the caller dealt with by hand (or that need no undo), so
// Run neither refuses over them nor undoes them. A name is the call's key as
// the run page shows it ("charge#0"), and inside a child the parent's call
// first ("pay#0/charge#0"); the call of a child ("pay#0") names nothing by itself.
// A reset renames calls (the one it moves becomes "a1/charge#0", and the call run
// again takes "charge#0"), so take names from Plan or from the latest refusal, never
// from one before a reset. When both calls went out under one key they are one
// effect, and either name settles it, also that of a call that was refused. But when two
// actions sent that key and each may have done something, each is named by itself.
//
// In a run that used ContinueAsNew each name begins with its generation, and the work of
// a Spawn's child has the child's item after the Spawn, with its whole hash:
// "g3/month#0/<hash>#0/charge#0".
//
// "g<n>" alone names a whole generation that was pruned, and "~body" a body that worked
// outside any saved call ("pay#0/~body" for a child's). The name of an older attempt of a
// plain job ("a1/~body") settles that attempt alone: a body may have done other work the
// next time, so Run asks for the newer one too.
//
// A skipped effect is not marked as given back, since you may have kept it. So when you gave
// it back by hand, do not resume the run, and do not reset it under the old key: the run would
// go on with what you gave back. Start a new run, or reset with its call in NextKey;
// a cancelled run takes no reset.
//
// A name that settles nothing is refused with workflow.ErrMisuse, before anything is
// undone: the effect that was meant would be given back a second time. It is one that the
// run does not have, or that of a call or a body that did nothing: it was refused, or only
// looked. The error lists the names that settle something.
func Skip(keys ...string) Option { return skipOption(keys) }

// FlowName is the name of the flow that undoes one effect. Its run id is the
// id of the run that made the effect, then "/undo-" and a hash of the generation
// that made it, the effect's key and its record ("order-1/undo-3f9a..."), or "undo-"
// and a longer hash when that is over 255 characters. So a new run that gets the id of
// one that is gone never takes over an undo run of that one.
const FlowName = "workflow.undo"

// Run undoes the effects of target on store, newest first. Calling it again is safe: after
// a crash, after an undo that failed, or with other actions or Skip keys it undoes only
// what is not undone yet. On an error, Result.Undone lists the effects undone before it.
// The actions are passed because no worker is there to know them by name.
//
// The provider has to match two calls of an Undo by workflow.CallKey. Each effect is
// undone by a run of its own, named from the effect alone, so one whose undo is saved as
// done is not undone again, whatever Run calls reach it. But an Undo that was cut off
// before that save, or that two Run calls reach at once, may be called twice, under one
// key, and an undo that failed runs again under its own.
//
// Run refuses with ErrNotCovered, before undoing anything, a success of an action that is
// not keyed after a try that failed or whose worker crashed (that try may have made an
// effect too), and a payload its action cannot read. When the codec only cannot open one now,
// or not on this host, it refuses with ErrNotOpened: call Run again later, or where the key is
// held, and give nothing back by hand. It refuses with ErrNotStopped a
// target that has not stopped, a run below it or above it that has not, and one that a
// reset or resume moves while Run undoes it, checked before each effect and once more at
// the end: wait, and call Run again. A child run undone alone is refused with
// workflow.ErrMisuse when a compensation above it gave back, or may have, something that
// it or a run below it did: undo the topmost run instead. So is an undo run: what gives
// something back is never undone. A dry run is refused with workflow.ErrMisuse too: its
// effects never happened.
//
// Effects are counted by key: for an action that declares workflow.Keyed, every success
// under one key is one effect, undone once with its newest result; for any other action
// each success is its own effect. So a charge that a reset made again under a new key
// (ResetRequest.NextKey) is a second effect. Every call plans again from the target as it
// is now, so effects a reset made since are covered too: Seen refuses instead when they
// are not in the plan that somebody looked at.
//
// An effect that a done compensation gave back (workflow.Compensating) is not undone
// again, also when it gave back a part: that call speaks for the whole effect. It is in
// Result.GivenBack, with the call that did it. The compensation of a Call gave back what
// the last attempt of its child did. What the child's earlier attempts did is undone when
// the child ended done and the call took its result. When it failed, its error named that
// work too, and when the call timed out, the flow was told of none of it. Then nobody can
// say whether the compensation was for that too: Run refuses it, and what the runs below
// that child left, with ErrNotCovered. So it does with all that a child did which had not
// stopped when the compensation was made, as after a Timeout, unless it is known to have
// begun later: then Run undoes it. And so it does with what the child could not give back
// itself, however it ended: its result may have named that, and the caller may have given
// it back. A compensation made after a reset also gave back what the call did before it,
// when the call was asked for again under the same key and refused.
//
// An undo run counts by its call: once that gave the effect back, the effect is undone, also
// when the run failed or was cancelled after it. One that stopped as changed or was cancelled
// before it gave its effect back is not taken up by a second Run, which returns its error
// again. One stops as changed when this package saves
// other calls than the version that began it: finish it with that version. For a cancelled
// one, look at the provider, since its call may have been cut off. Give back by hand what still
// stands and name it in Skip, and Run goes on with the others. Plan says it before, in
// PlannedEffect.Stuck.
//
// Inside a flow call Run in an action or a workflow.Run. With a flow's own Ctx, also in the
// body of a plain job, it is refused with workflow.ErrMisuse and changes nothing.
//
// Run sets no time limit for an Undo: one whose provider never answers holds Run. Give ctx a
// deadline, or the client one: a Run that was cut off goes on where it was when called again.
//
// Never delete an undo run by hand: the undo runs are all that says what was undone. A
// prune keeps each as long as the run whose effect it undid, and it counts the age of that
// run from its end or the last Run that found something to undo, whichever is later. So
// after an error call Run again within the engine.Retention: later the target is gone, with
// what is still to give back. When one is gone all the same, because somebody deleted it,
// Run undoes that effect again, under another workflow.CallKey: Plan says which effects it
// knows to be undone.
func Run(ctx context.Context, store journal.InlineStore, target workflow.RunID, actions []Action, opts ...Option) (Result, error) {
	if err := mayBegin(ctx, store); err != nil {
		return Result{}, err
	}
	p, byName, err := prepare(ctx, store, target, actions, opts)
	if err != nil {
		return Result{}, err
	}
	res := Result{Passed: p.passed, GivenBack: p.givenBack, Skipped: p.skipped}
	if err := markRuns(ctx, store, target, p.effects); err != nil { // before the check below, so a reset comes before both or finds the mark
		return res, err
	}
	for _, e := range p.effects {
		if err := checkUnchanged(ctx, store, p.digests); err != nil {
			return res, err
		}
		if err := undoEffect(ctx, store, byName[e.Action], e); err != nil {
			return res, err
		}
		res.Undone, res.Runs = append(res.Undone, e.Path), append(res.Runs, e.undoRun())
	}
	// An effect made while the last one was undone is not covered.
	if err := checkUnchanged(ctx, store, p.digests); err != nil {
		return res, err
	}
	return res, nil
}

// mayBegin refuses what no undo run could begin with. It comes before the marks: with them and
// nothing given back, the target could not go on any more.
func mayBegin(ctx context.Context, store journal.InlineStore) error {
	if err := hostkit.HostCall(ctx, "undo.Run"); err != nil {
		return err
	}
	if ctx.Value(journal.FlowMarker{}) != nil { // the body of a plain job, which RunInline refuses
		return fmt.Errorf("%w: undo.Run in the body of a plain job: it runs flows of its own, so call it inside a Do or Run", workflow.ErrMisuse)
	}
	if c := journal.CodecOf(store); c != nil {
		return hostkit.CheckCodec(c)
	}
	return nil
}

// prepare plans target's undo for Run and Plan, with the actions by name.
func prepare(ctx context.Context, store journal.InlineStore, target workflow.RunID, actions []Action, opts []Option) (plan, map[string]Action, error) {
	if target == "" {
		return plan{}, nil, fmt.Errorf("%w: an undo of a run with an empty id: a ref by flow and key has none, and Engine.Info gives it", workflow.ErrMisuse)
	}
	set := settings{skip: map[string]bool{}}
	for _, o := range opts {
		if o != nil {
			o.undoOpt(&set)
		}
	}
	byName := map[string]Action{}
	for _, a := range actions {
		if a == nil {
			continue
		}
		if a.Name() == "" { // a Run has no action either, and its effect is not this one's
			return plan{}, nil, fmt.Errorf("%w: an undo action has no name", workflow.ErrMisuse)
		}
		if _, ok := byName[a.Name()]; ok {
			return plan{}, nil, fmt.Errorf("%w: two undo actions named %q", workflow.ErrMisuse, a.Name())
		}
		byName[a.Name()] = a
	}
	p, err := planFor(ctx, store, target, byName, set.skip)
	if err == nil {
		err = p.checkSeen(target, set.seen)
	}
	return p, byName, err
}
