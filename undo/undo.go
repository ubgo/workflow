// Package undo undoes what a finished, failed or changed run made: it starts
// a run of its own that calls the undo of every finished Do of the target, of
// its old attempts and of every child run its Call and Spawn records started,
// newest first. It is a library on the root package's exported names and the
// journal seam, never part of the contract (design 4.7).
//
// Undo is never automatic. It refuses, and undoes nothing, while any finished
// Do has no undo action passed, or any Do may have happened with an unknown
// result, unless Skip names it: a partial rollback is never reported as a
// success. A run that has not stopped (queued, running or waiting) is
// refused: it may still make effects.
//
// Only Do calls are effects: a workflow.Run is code inside the flow, which
// undo cannot call again. Work with an outside effect belongs in an action.
package undo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"

	workflow "github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// ErrNotCovered: the run has effects undo cannot cover: a finished Do with no
// undo action passed, a Do that may have happened with an unknown result, a
// compensation whose outcome is unknown, or a success whose key cannot be
// told. Nothing was undone.
var ErrNotCovered = errors.New("undo: effects not covered")

// Undoer is an optional interface of a workflow.Action that can remove what
// it made. Undo gets the call's input and the result it saved. It must be
// safe to run twice: an undo that crashes after the provider acted runs it
// again. workflow.CallKey(ctx) is the same when a crashed undo resumes, so
// send it to the provider as its idempotency key; an undo run that is reset
// runs its steps under new keys.
type Undoer[In, Out any] interface {
	CanUndo() bool
	Undo(ctx context.Context, in In, out Out) error
}

// Action is an action the undo run can call by name. Make one with Undoable.
// It is sealed, so it grows by methods.
type Action interface {
	Name() string
	undo(ctx context.Context, d decoder, in, out []byte) error
}

type undoable[In, Out any] struct {
	name string
	u    Undoer[In, Out]
}

func (x undoable[In, Out]) Name() string { return x.name }

func (x undoable[In, Out]) undo(ctx context.Context, d decoder, in, out []byte) error {
	var i In
	var o Out
	if err := d.input(ctx, in, &i); err != nil {
		return err
	}
	if err := d.output(ctx, out, &o); err != nil {
		return err
	}
	return x.u.Undo(ctx, i, o)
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
// first ("pay#0/charge#0").
func Skip(keys ...string) Option { return skipOption(keys) }

// Result lists the effects an undo run undid, in the order it undid them.
type Result struct {
	Undone []string `json:"undone"`
}

// FlowName is the name of the flow an undo runs as. Its run id is the
// target's with "/undo-" and a hash after it (see Run).
const FlowName = "workflow.undo"

// Run undoes the effects of target on store, newest first, as a run of its
// own, so an undo that crashes halfway resumes without undoing anything twice
// when Run is called again with the same actions and options. The undo run's
// id is the target's with "/undo-" and a hash of the target's state (its
// generation, attempt and newest call record; a signal kept after it stopped
// does not count), the action names and the Skip keys after it: a target that
// moved on (a reset that made new effects) or other options get an undo run
// of their own, never the saved result of an earlier one. The actions are
// passed because no worker is there to know them by name.
//
// An undo run that failed (an undo action failed for good) is resumed when
// Run is called again with the same actions and options: the undos it
// finished stay done and the failed one runs again under its own key. On an
// error, Result.Undone still lists the effects this call saw undone.
//
// Effects are counted by key: for an action that declares workflow.Keyed,
// every success under one key is one effect, undone once with its newest
// result; for any other action each success is its own effect. An effect
// that a done compensation already undid (the saga link) is not undone
// again, and neither is anything in a child whose Call it undid. A rehearsal
// (a dry run) is refused with workflow.ErrMisuse: its effects never happened.
func Run(ctx context.Context, store journal.InlineStore, target workflow.RunID, actions []Action, opts ...Option) (Result, error) {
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
			return Result{}, fmt.Errorf("%w: two undo actions named %q", workflow.ErrMisuse, a.Name())
		}
		byName[a.Name()] = a
	}
	v, err := store.View(ctx, target)
	if err != nil {
		return Result{}, err
	}
	id := undoRunID(v, byName, set.skip)
	// Check first, so a refusal starts no undo run; an undo run already
	// saved resumes from its own saved plan instead.
	if _, err := store.View(ctx, id); errors.Is(err, journal.ErrNotFound) {
		if _, err := planFor(ctx, store, target, byName, set.skip); err != nil {
			return Result{}, err
		}
	} else if err != nil {
		return Result{}, err
	}
	var undone []string // what this call saw undone, kept when the run fails
	fl := workflow.Define(FlowName, func(ctx workflow.Ctx, t workflow.RunID) (Result, error) {
		undone = nil
		steps, err := workflow.Run(ctx, "plan", func(c context.Context) ([]step, error) {
			steps, err := planFor(c, store, t, byName, set.skip)
			if errors.Is(err, ErrNotCovered) || errors.Is(err, workflow.ErrMisuse) {
				err = workflow.Permanent(err) // a refusal; no retry changes it
			}
			return steps, err
		})
		if err != nil {
			return Result{}, err
		}
		// Every action the saved plan names is here before the first undo, so
		// the run never stops halfway for want of one.
		for _, s := range steps {
			if byName[s.Action] == nil {
				return Result{}, fmt.Errorf("%w: no undo action %q for %s", ErrNotCovered, s.Action, s.Path)
			}
		}
		var res Result
		for _, s := range steps {
			if _, err := workflow.Run(ctx, s.ID, func(c context.Context) (bool, error) {
				return true, byName[s.Action].undo(c, decoder{store: store, s: s}, s.Input, s.Output)
			}); err != nil {
				return res, err
			}
			res.Undone = append(res.Undone, s.Path)
			undone = res.Undone
		}
		return res, nil
	})
	run := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf(id)}
	if from, err := failedAt(ctx, store, id); err != nil {
		return Result{}, err
	} else if from != "" {
		run = append(run, workflow.ResetFrom(from))
	}
	res, err := workflow.RunInline(ctx, fl, target, run...)
	if err != nil {
		return Result{Undone: undone}, err
	}
	return res, nil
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

// undoRunID names the undo run of v with these actions and Skip keys.
func undoRunID(v journal.View, byName map[string]Action, skip map[string]bool) workflow.RunID {
	var newest int64
	for _, r := range records(v) { // calls only: a signal kept later is no new effect
		newest = max(newest, r.Seq)
	}
	names := slices.Sorted(maps.Keys(byName))
	skips := slices.Sorted(maps.Keys(skip))
	h := sha256.New()
	fmt.Fprintf(h, "%s\x00%s\x00%d\x00%d\x00%d\x00%q\x00%q", v.Run, v.Instance, v.Generation, v.Attempt, newest, names, skips)
	sum := hex.EncodeToString(h.Sum(nil))
	if id := string(v.Run) + "/undo-" + sum[:16]; len(id) <= maxRunKey {
		return workflow.RunID(id)
	}
	return workflow.RunID("undo-" + sum[:32])
}
