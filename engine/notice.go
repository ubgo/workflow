package engine

import (
	"context"
	"log/slog"

	"github.com/ubgo/workflow"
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

// rowNotice is a notice of row's run at status. Its error is the saved form
// (hostkit.Shown), never a live one.
func (e *Engine) rowNotice(row RunRow, status workflow.RunStatus) journal.Observed {
	o := journal.Observed{Run: row.ID, Flow: row.Flow, Version: row.Pin, Instance: row.Instance, Generation: row.Generation,
		Attempt: row.Attempt, Status: status}
	if status == row.Status {
		o.Err = hostkit.Shown(e.opt.codes, status, row.Err)
		o.Call, o.Code = hostkit.Failure(e.opt.codes, o.Err)
	}
	return o
}

// noticeCreated tells the observers about each run a Create wrote; a run
// the key already named was not created, and gets none. Version 0 is the
// flow's current version, as the write read it.
func (e *Engine) noticeCreated(runs []NewRun, cs []Created) {
	if e.observer() == nil || len(cs) != len(runs) {
		return
	}
	for i, c := range cs {
		if c.Existing {
			continue
		}
		nr := runs[i]
		e.notice(journal.Observed{Run: c.ID, Flow: nr.Flow, Version: nr.Version, Instance: nr.Instance, Generation: 1, Attempt: 1,
			Status: journal.RunCreated})
	}
}

// noticeRow tells the observers that an operator's write set the run's
// status, with the run as it was read before the write (a resume keeps the
// instance and the version).
func (e *Engine) noticeRow(_ context.Context, before RunRow, status workflow.RunStatus) {
	if e.observer() == nil {
		return
	}
	e.notice(e.rowNotice(before, status))
}

// noticeAfter is noticeRow with the run read again after the write, for a
// reset, which may change its instance and version; the read before stands
// in when the read fails.
func (e *Engine) noticeAfter(ctx context.Context, before RunRow, status workflow.RunStatus) {
	if e.observer() == nil {
		return
	}
	row := before
	_ = e.backend(ctx, "Get", func(ctx context.Context) error {
		r, err := e.be.Get(ctx, workflow.RunRef{ID: before.ID})
		if err == nil {
			row = r
		}
		return err
	})
	e.notice(e.rowNotice(row, status))
}

// noticeCancel tells the observers of a cancel that ended the run in its own
// write. A running run only gets the request: its pass ends it and sends the
// notice. A run that had ended already gets none. A run a worker claims
// between the Cancel's read and its write, and whose pass ends it before the
// read below, gets two notices: the backend's Cancel does not say which write
// ended the run (build notes).
func (e *Engine) noticeCancel(ctx context.Context, before RunRow) {
	if e.observer() == nil || before.Status == journal.RunRunning || before.Status.Ended() {
		return
	}
	var row RunRow
	if err := e.backend(ctx, "Get", func(ctx context.Context) error {
		var err error
		row, err = e.be.Get(ctx, workflow.RunRef{ID: before.ID})
		return err
	}); err != nil || row.Status != journal.RunCancelled {
		return // claimed in between: the pass that ends it sends the notice
	}
	e.notice(e.rowNotice(row, journal.RunCancelled))
}
