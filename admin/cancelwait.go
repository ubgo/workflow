package admin

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// CancelWait says what a running run that was asked to cancel still waits
// for: a cancel never leaves a call behind, so the run ends when the calls in
// flight have returned.
type CancelWait struct {
	Calls   []string `json:"calls,omitempty"`   // the keys of the running calls, oldest first, the first MaxCancelCalls
	Running int      `json:"running,omitempty"` // how many calls run in all
	Summary string   `json:"summary"`           // what the run waits for, in words
}

// MaxCancelCalls bounds the calls a CancelWait names.
const MaxCancelCalls = 10

// inFlight reports whether a record is a call whose function runs now. A
// child, a sleep or a wait holds no cancel up.
func inFlight(r journal.Record) bool {
	return r.Status == journal.StatusRunning && (r.Kind == journal.KindDo || r.Kind == journal.KindRun)
}

// cancelWait is what row's cancel waits for; nil when nobody asked for one, or
// the run has stopped since, which ends the asking. running are the calls in
// flight, when history says they were read.
func (a *Admin) cancelWait(ctx context.Context, row backend.RunRow, history bool, running []string) (*CancelWait, error) {
	if !row.CancelAsked {
		return nil, nil
	}
	now, err := a.eng.Backend().Now(ctx)
	if err != nil {
		return nil, err
	}
	return cancelWaitAt(now, row, history, running), nil
}

// cancelWaitAt is cancelWait at the backend's time now: a run whose lease is
// over has no worker of its own that could end it, only the next one that runs.
func cancelWaitAt(now time.Time, row backend.RunRow, history bool, running []string) *CancelWait {
	w := &CancelWait{Calls: running[:min(len(running), MaxCancelCalls)], Running: len(running)}
	node := ""
	if row.Node != "" {
		node = " (" + row.Node + ")"
	}
	hold := fmt.Sprintf(" A call that does not listen to its ctx keeps the run and its key until it returns. Only stopping the worker%s ends the run sooner: soon after its lease is over.", node)
	switch {
	case !row.LeaseEnd.IsZero() && !now.Before(row.LeaseEnd):
		w.Summary = fmt.Sprintf("Its worker%s no longer answers. The run ends as soon as any worker runs.", node)
	case !history:
		w.Summary = "The run ends when the calls it makes now have returned. This backend cannot show which calls run." + hold
	case w.Running == 0:
		w.Summary = "No call is running. The run ends when its worker has seen the request."
	default:
		w.Summary = "The run ends when " + w.names() + " returned." + hold
	}
	return w
}

// names lists the running calls, with the verb.
func (w *CancelWait) names() string {
	s := strings.Join(w.Calls, ", ")
	if more := w.Running - len(w.Calls); more > 0 {
		s += fmt.Sprintf(" and %d more", more)
	}
	if w.Running == 1 {
		return s + " has"
	}
	return s + " have"
}
