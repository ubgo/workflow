package engine

import (
	"context"
	"log/slog"
	"slices"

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

// shown is err for the log in its saved form, which quotes no payload, with its stack when
// it is a panic.
func (e *Engine) shown(err error) any {
	msg := e.saved(err).Msg
	if stack := stackOf(err); stack != nil {
		return stackedText{msg, stack}
	}
	return msg
}

// stackedText is the text of a panic and where it came from.
type stackedText struct {
	text  string
	stack []byte
}

func (s stackedText) Error() string { return s.text }

// Stack is where the code panicked.
func (s stackedText) Stack() []byte { return s.stack }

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
		var first *raised
		for _, f := range obs {
			if r := caught(func() { f(o) }); r != nil && first == nil {
				first = r
			}
		}
		if first != nil {
			panic(first)
		}
	}
}

// hooksOf gives a pass the engine's hooks, wrapped by the core's own wrapper
// (hostkit.WatchHooks, the one RunInline uses). Hooks only watch, so a hook's panic
// is recovered there, logged once as an error, and changes nothing. A Before that
// panicked leaves the ctx as it got it.
func (e *Engine) hooksOf() []journal.Hooks {
	if len(e.opt.hooks) == 0 {
		return nil
	}
	hs := slices.Clone(e.opt.hooks)
	for i, h := range hs {
		if before := h.Before; before != nil {
			hs[i].Before = func(ctx context.Context, c journal.CallInfo) (next context.Context) {
				apart(func() { next = before(ctx, c) })
				return next
			}
		}
		if after := h.After; after != nil {
			hs[i].After = func(ctx context.Context, c journal.CallInfo, res journal.CallResult) {
				apart(func() { after(ctx, c, res) })
			}
		}
	}
	return hostkit.WatchHooks(hs, func(what string, c journal.CallInfo, v any) {
		e.logf(slog.LevelError, "a hook panicked", "hook", what, "run", c.Run, "pass", c.Pass, "call", c.Key, "panic", v)
	})
}

// tell tells of the end of a pass whose running notice was sent: that the run
// continued, how the pass ended, and then the rest (tellOthers).
func (p *pass) tell(end passEnd) {
	if end.next != "" {
		p.emit(journal.Observed{Status: journal.RunContinued, Next: end.next})
	}
	p.emit(end.notice)
	p.tellOthers(end)
}

// tellBeforePass tells of a run that left before any pass started. A status that
// was settled (a timeout found first, a refused admission) is a status change, not
// a pass end; that the run goes back is no news.
func (p *pass) tellBeforePass(end passEnd) {
	if end.notice.Left == journal.PassSettled {
		o := p.fill(end.notice)
		o.Left, o.Pass = "", "" // no pass ran: the notice is from none
		p.e.notice(o)
	}
	p.tellOthers(end)
}

// tellOthers tells the observers of the other runs the end changed, and then the
// log what is left to say.
func (p *pass) tellOthers(end passEnd) {
	own := p.id
	if end.ownToo {
		own = ""
	}
	p.e.noticeChanges(end.changes, own)
	if end.explains != nil {
		end.explains()
	}
}

// emit tells the observers about the run. A panic in an observer is logged
// and goes no further: the worker lives on.
func (p *pass) emit(o journal.Observed) {
	p.e.notice(p.fill(o))
}

// notify tells the observers about the run and lets a panic through, for
// holding to give the run back.
func (p *pass) notify(o journal.Observed) {
	if f := p.e.observer(); f != nil {
		f(p.fill(o))
	}
}

// fill names the run, the attempt and this pass on a notice of the pass.
func (p *pass) fill(o journal.Observed) journal.Observed {
	o.Run, o.Pass, o.Flow, o.Version, o.Attempt = p.id, p.pid, p.c.Row.Flow, p.c.Body, p.c.Begun.Attempt
	if o.Instance == "" { // a continue's end names the new generation
		o.Instance, o.Generation = p.c.Begun.Instance, p.c.Begun.Generation
	}
	return o
}
