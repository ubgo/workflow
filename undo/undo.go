// Package undo undoes what a finished, failed or changed run made: it calls
// the undo of every finished Do of the target, of its old attempts and of
// every child run its Call and Spawn records started, newest first, each as
// a run of its own. It is a library on the root package's exported names and the
// journal seam, never part of the contract (design 4.7).
//
// Undo is never automatic. It refuses, and undoes nothing, while any finished
// Do has no undo action passed, or any Do may have happened with an unknown
// result, unless Skip names it: a partial rollback is never reported as a
// success. A run that has not stopped (queued, running or waiting) is
// refused: it may still make effects.
//
// Only a Do can be undone, so work with an outside effect belongs in an
// action. A body that worked outside any saved call (a plain job, or a flow
// that did its work in its body), and is done or may have done it, is refused
// as "~body" until Skip names it. A workflow.Run has no undo by its
// definition: undo passes over it, and Result.Passed names it.
package undo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	workflow "github.com/ubgo/workflow"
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
	CanUndo() bool
	Undo(ctx context.Context, in In, out Out) error
}

// Action is an action the undo run can call by name. Make one with Undoable.
// It is sealed, so it grows by methods.
type Action interface {
	Name() string
	undo(ctx context.Context, d decoder, in, out []byte) error
	check(ctx context.Context, d decoder, in, out []byte) error
}

type undoable[In, Out any] struct {
	name string
	u    Undoer[In, Out]
}

func (x undoable[In, Out]) Name() string { return x.name }

func (x undoable[In, Out]) undo(ctx context.Context, d decoder, in, out []byte) error {
	i, o, err := x.open(ctx, d, in, out)
	if err != nil {
		return err
	}
	return x.u.Undo(ctx, i, o)
}

func (x undoable[In, Out]) check(ctx context.Context, d decoder, in, out []byte) error {
	_, _, err := x.open(ctx, d, in, out)
	return err
}

func (x undoable[In, Out]) open(ctx context.Context, d decoder, in, out []byte) (In, Out, error) {
	var i In
	var o Out
	if err := d.input(ctx, in, &i); err != nil {
		return i, o, err
	}
	err := d.output(ctx, out, &o)
	return i, o, err
}

// Undoable makes the undo Action of a, by a's name. It returns false when a
// has no undo (no Undoer, or CanUndo false).
func Undoable[In, Out any](a workflow.Action[In, Out]) (Action, bool) {
	u, ok := any(a).(Undoer[In, Out])
	if !ok || !u.CanUndo() {
		return nil, false
	}
	return undoable[In, Out]{name: a.Name(), u: u}, true
}

// Option is an option of Run. It is sealed: only this package makes one.
type Option interface{ undoOpt(*settings) }

type settings struct{ skip map[string]bool }

type skipOption []string

func (s skipOption) undoOpt(c *settings) {
	for _, k := range s {
		c.skip[k] = true
	}
}

// Skip names effects the caller dealt with by hand (or that need no undo), so
// Run neither refuses over them nor undoes them. A name is the call's key as
// the run page shows it ("charge#0"), and inside a child the parent's call
// first ("pay#0/charge#0"). A reset renames calls (the one it moves becomes
// "a1/charge#0", and the call run again takes "charge#0"), so take names from
// the latest refusal, never from one before a reset. "g<n>" names a whole
// generation that was pruned, and "~body" a body that worked outside any saved
// call ("pay#0/~body" for a child's).
func Skip(keys ...string) Option { return skipOption(keys) }

// FlowName is the name of the flow that undoes one effect. Its run id is the
// id of the run that made the effect, then "/undo-" and a hash of the
// effect's key and record ("order-1/undo-3f9a..."), or "undo-" and a longer
// hash when that is over 255 characters.
const FlowName = "workflow.undo"

// Run undoes the effects of target on store, newest first. Each effect is
// undone by a run of its own, named from the effect alone, so an effect is
// undone once whatever Run calls reach it: calling Run again after a crash,
// after an undo that failed, or with other actions or Skip keys undoes only
// what is not undone yet, and an undo that failed runs again under its own
// key. Every call plans again from the target as it is now, so effects a
// reset made since are covered too. On an error, Result.Undone lists the
// effects undone before it. The actions are passed because no worker is
// there to know them by name.
//
// Effects are counted by key: for an action that declares workflow.Keyed,
// every success under one key is one effect, undone once with its newest
// result; for any other action each success is its own effect. An effect
// that a done compensation gave back (the saga link) is not undone again. The
// compensation of a Call gave back what the last attempt of its child did, so
// what the child's earlier attempts did is undone. A rehearsal
// (a dry run) is refused with workflow.ErrMisuse: its effects never happened.
//
// Run refuses with ErrNotCovered, before undoing anything, a success of an
// action that is not keyed after a try that failed or whose worker crashed
// (that try may have made an effect too), and a payload its action cannot
// open. A child run undone alone is refused with workflow.ErrMisuse while
// a run above it has not stopped, or when a compensation above it gave back,
// or may have, something that it or a run below it did: undo the topmost run
// instead. A target
// or child that has not stopped is refused with
// workflow.ErrMisuse, and so is one that a reset or resume moves while Run
// undoes it, checked before each effect and once more at the end: call Run
// again.
func Run(ctx context.Context, store journal.InlineStore, target workflow.RunID, actions []Action, opts ...Option) (Result, error) {
	p, byName, err := prepare(ctx, store, target, actions, opts)
	if err != nil {
		return Result{}, err
	}
	res := Result{Passed: p.passed}
	for _, s := range p.steps {
		if err := still(ctx, store, p.at); err != nil {
			return res, err
		}
		if err := undoStep(ctx, store, byName[s.Action], s); err != nil {
			return res, err
		}
		res.Undone, res.Runs = append(res.Undone, s.Path), append(res.Runs, s.undoRun())
	}
	// An effect made while the last one was undone is not covered.
	if err := still(ctx, store, p.at); err != nil {
		return res, err
	}
	return res, nil
}

// prepare plans target's undo for Run and Plan, with the actions by name.
func prepare(ctx context.Context, store journal.InlineStore, target workflow.RunID, actions []Action, opts []Option) (plan, map[string]Action, error) {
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
		if _, ok := byName[a.Name()]; ok {
			return plan{}, nil, fmt.Errorf("%w: two undo actions named %q", workflow.ErrMisuse, a.Name())
		}
		byName[a.Name()] = a
	}
	p, err := planFor(ctx, store, target, byName, set.skip)
	return p, byName, err
}

// stepInput is what an undo run of one effect saves as its input: only what
// never changes for that effect, so a later plan that reaches it again (the
// target was reset since, or a newer success under the same key came back)
// reaches the same run. The payloads come from the plan.
type stepInput struct {
	Action string         `json:"action"`
	Run    workflow.RunID `json:"run"`
	Effect string         `json:"effect"`
}

// undoStep undoes one effect as a run of its own, named from the effect
// alone: a run already done returns its saved result and undoes nothing
// again, whichever Run call or options reach it; a run that failed is reset
// from its call, which a keyed Do runs again under the same key. Two Run
// calls at once may both reset one failed undo run, so its Undo may run
// twice under one CallKey: an Undoer must be idempotent by that key.
func undoStep(ctx context.Context, store journal.InlineStore, a Action, s step) error {
	in := stepInput{Action: s.Action, Run: s.Run, Effect: s.ID}
	fl := workflow.Define(FlowName, func(ctx workflow.Ctx, in stepInput) (bool, error) {
		return workflow.Do(ctx, "undo", stepAction{a: a, store: store, s: s}, in)
	})
	id := stepRunID(s)
	opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf(id)}
	from, err := failedAt(ctx, store, id)
	if err != nil {
		return err
	}
	if from != "" {
		opts = append(opts, workflow.ResetFrom(from))
	}
	_, err = workflow.RunInline(ctx, fl, in, opts...)
	return err
}

// stepAction calls one effect's undo. It is keyed: a reset of its run sends
// the same workflow.CallKey to the provider unless the undo said a definite no.
type stepAction struct {
	a     Action
	store journal.InlineStore
	s     step
}

func (x stepAction) Name() string { return "undo:" + x.s.Action }
func (stepAction) Keyed() bool    { return true }
func (x stepAction) Run(ctx context.Context, _ stepInput) (bool, error) {
	return true, x.a.undo(ctx, decoder{store: x.store, s: x.s}, x.s.Input, x.s.Output)
}

// failedAt is the call a failed undo run failed at, to resume it from there;
// "" when the run is new, or did not fail at a call.
func failedAt(ctx context.Context, store journal.InlineStore, id workflow.RunID) (string, error) {
	v, err := store.View(ctx, id)
	if errors.Is(err, journal.ErrNotFound) {
		return "", nil
	}
	if err != nil || v.Status != journal.RunFailed {
		return "", err
	}
	key, seq := "", int64(-1)
	for _, r := range v.Records {
		if r.Status == journal.StatusFailed && r.Seq > seq {
			key, seq = r.Key, r.Seq
		}
	}
	return key, nil
}

// maxRunKey is the longest run id an author may give (the root's run key
// rule).
const maxRunKey = 255

// stepRunID names the undo run of one effect: the run that made it, and a
// hash of that run, the effect's key and its record's place in the store.
func stepRunID(s step) workflow.RunID {
	if id := string(s.Run) + "/" + s.ID; len(id) <= maxRunKey {
		return workflow.RunID(id)
	}
	h := sha256.Sum256([]byte(string(s.Run) + "\x00" + s.ID))
	return workflow.RunID("undo-" + hex.EncodeToString(h[:16]))
}
