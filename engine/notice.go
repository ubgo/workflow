package engine

import (
	"log/slog"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// notice hands one notice to the observers: the one choke point every notice
// of the engine goes through, a pass's and an operator call's alike. A panic
// in an observer is logged and goes no further.
func (e *Engine) notice(o journal.Observed) {
	f := e.observer()
	if f == nil {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			e.logf(slog.LevelError, "an observer panicked", "run", o.Run, "status", o.Status, "panic", r)
		}
	}()
	f(o)
}

// saved is err as the journal keeps it under this host's codes and codec.
func (e *Engine) saved(err error) *journal.SavedError {
	return hostkit.Save(e.opt.codes, err)
}

// noticeCreated sends a notice for each run that a Create made. A run that the
// key already named was not made and gets none. Version 0 is the flow's current
// version, as the write read it.
func (e *Engine) noticeCreated(runs []backend.NewRun, cs []backend.Created) {
	if e.observer() == nil || len(cs) != len(runs) {
		return
	}
	for i, c := range cs {
		e.noticeChanges(c.Changes, "")
		if c.Existing || c.ID == "" {
			continue
		}
		nr := runs[i]
		e.notice(journal.Observed{Run: c.ID, Flow: nr.Flow, Version: nr.Version, Instance: nr.Instance, Generation: 1, Attempt: 1,
			Status: journal.RunCreated})
	}
}

// changeNotice is the notice of one status change a write answered.
func (e *Engine) changeNotice(c journal.Change) journal.Observed {
	o := journal.Observed{
		Run:        c.Run,
		Flow:       c.Flow,
		Version:    c.Version,
		Instance:   c.Instance,
		Generation: c.Generation,
		Attempt:    c.Attempt,
		Status:     c.Status,
	}
	o.Err = hostkit.Shown(e.opt.codes, c.Status, c.Err)
	o.Call, o.Code = hostkit.Failure(e.opt.codes, o.Err)
	return o
}

// noticeChanges sends a notice for each status change that a write returned,
// after that write was saved. It leaves out own, the run whose pass made the
// write, since the pass sends that one itself.
func (e *Engine) noticeChanges(cs []journal.Change, own workflow.RunID) {
	if e.observer() == nil {
		return
	}
	for _, c := range cs {
		if c.Run != own {
			e.notice(e.changeNotice(c))
		}
	}
}

// observer is all observers of the engine as one, or nil. Each gets every
// notice. When one panics the others are still called, and then the panic is
// raised.
func (e *Engine) observer() journal.Observer {
	obs := e.opt.observers
	if len(obs) == 0 {
		return nil
	}
	return func(o journal.Observed) {
		var first any
		for _, f := range obs {
			if v := panicOf(f, o); v != nil && first == nil {
				first = v
			}
		}
		if first != nil {
			panic(first)
		}
	}
}

// panicOf calls an observer and returns the value it panicked with, or nil.
func panicOf(f journal.Observer, o journal.Observed) (v any) {
	defer func() { v = recover() }()
	f(o)
	return nil
}

// hooksOf gives a pass the engine's hooks, wrapped by the core's own wrapper
// (hostkit.WatchHooks, the one RunInline uses): hooks are watch-only, so a hook's panic is recovered there, logged at Error once and
// changes nothing. A Before that panicked leaves the ctx as it got it.
func (e *Engine) hooksOf() []journal.Hooks {
	if len(e.opt.hooks) == 0 {
		return nil
	}
	return hostkit.WatchHooks(e.opt.hooks, func(what string, c journal.CallInfo, v any) {
		e.logf(slog.LevelError, "a hook panicked", "hook", what, "run", c.Run, "pass", c.Pass, "call", c.Key, "panic", v)
	})
}
