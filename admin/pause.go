package admin

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
)

// Pause stops claims of a queue or a flow; backend.PauseTarget{} is the
// default queue. A target naming both is refused by the engine.
func (a *Admin) Pause(ctx context.Context, t backend.PauseTarget) error {
	if err := a.pauseTarget(t); err != nil {
		return err
	}
	return a.eng.Pause(ctx, t)
}

// Unpause lets claims of a paused queue or flow go on.
func (a *Admin) Unpause(ctx context.Context, t backend.PauseTarget) error {
	if err := a.pauseTarget(t); err != nil {
		return err
	}
	return a.eng.Unpause(ctx, t)
}

// pauseTarget checks the pause ability; the engine checks the target.
func (a *Admin) pauseTarget(backend.PauseTarget) error {
	return a.need(OpPause)
}

// PauseState is a paused queue or flow, or the default queue (Default). Over
// HTTP a pause body names exactly one of them, so an empty body pauses
// nothing.
type PauseState struct {
	Queue   string `json:"queue,omitempty"`
	Flow    string `json:"flow,omitempty"`
	Default bool   `json:"default,omitempty"`
}

// target is the engine's pause target p names, or an error when it names
// none or more than one.
func (p PauseState) target() (backend.PauseTarget, error) {
	n := 0
	for _, set := range []bool{p.Queue != "", p.Flow != "", p.Default} {
		if set {
			n++
		}
	}
	if n != 1 {
		return backend.PauseTarget{}, fmt.Errorf("%w: a pause names exactly one of a queue, a flow or the default queue", workflow.ErrMisuse)
	}
	return backend.PauseTarget{Queue: p.Queue, Flow: p.Flow}, nil
}

// pausingOf is how a pause target is shown.
func pausingOf(t backend.PauseTarget) PauseState {
	return PauseState{Queue: t.Queue, Flow: t.Flow, Default: t == backend.PauseTarget{}}
}

// Paused lists the paused queues and flows.
func (a *Admin) Paused(ctx context.Context) ([]PauseState, error) {
	if err := a.need(OpPause); err != nil {
		return nil, err
	}
	ts, err := a.eng.Paused(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]PauseState, 0, len(ts))
	for _, t := range ts {
		out = append(out, pausingOf(t))
	}
	return out, nil
}

// Queue is the live runs of one queue ("" is the default queue).
type Queue struct {
	Name    string `json:"name"`
	Queued  int    `json:"queued"`  // due, and not taken by a worker yet
	Delayed int    `json:"delayed"` // queued to start later, or to be tried again later
	Running int    `json:"running"`
	Waiting int    `json:"waiting"`
	Failed  int    `json:"failed"`
	Changed int    `json:"changed"`
	// OldestDue is the due time of the oldest of Queued: how long work waits.
	OldestDue time.Time `json:"oldestDue,omitzero"`
	Paused    bool      `json:"paused,omitempty"`
}

// QueueStats are the queues, and whether the count stopped at WithQueueScan.
type QueueStats struct {
	Queues    []Queue `json:"queues"`
	Scanned   int     `json:"scanned"`
	Truncated bool    `json:"truncated,omitempty"`
}

// count adds a run to the queue's numbers.
func (qu *Queue) count(r backend.RunRow, now time.Time) {
	switch r.Status {
	case workflow.StatusQueued:
		if r.DueAt.After(now) {
			qu.Delayed++
			return
		}
		qu.Queued++
		if due := r.DueAt; !due.IsZero() && (qu.OldestDue.IsZero() || due.Before(qu.OldestDue)) {
			qu.OldestDue = due
		}
	case workflow.StatusRunning:
		qu.Running++
	case workflow.StatusWaiting:
		qu.Waiting++
	case workflow.StatusFailed:
		qu.Failed++
	case workflow.StatusChanged:
		qu.Changed++
	}
}

// Queues counts the live runs of every queue, reading at most WithQueueScan runs.
func (a *Admin) Queues(ctx context.Context) (QueueStats, error) {
	if err := a.need(OpQueues); err != nil {
		return QueueStats{}, err
	}
	q := backend.RunQuery{Statuses: []workflow.RunStatus{workflow.StatusQueued, workflow.StatusRunning, workflow.StatusWaiting,
		workflow.StatusFailed, workflow.StatusChanged}, Limit: MaxLimit}
	now, err := a.eng.Backend().Now(ctx)
	if err != nil {
		return QueueStats{}, err
	}
	by := map[string]*Queue{}
	st := QueueStats{}
	for st.Scanned < a.opt.queueScan {
		q.Limit = min(MaxLimit, a.opt.queueScan-st.Scanned)
		p, err := a.eng.Query(ctx, q)
		if err != nil {
			return QueueStats{}, err
		}
		for _, r := range p.Runs {
			qu := by[r.Queue]
			if qu == nil {
				qu = &Queue{Name: r.Queue}
				by[r.Queue] = qu
			}
			qu.count(r, now)
		}
		st.Scanned += len(p.Runs)
		if p.Next == "" || len(p.Runs) == 0 {
			break
		}
		q.After = p.Next
		if st.Scanned >= a.opt.queueScan {
			st.Truncated = true
		}
	}
	if ok, _ := a.Supports(OpPause); ok {
		ps, err := a.eng.Paused(ctx)
		if err != nil {
			return QueueStats{}, err
		}
		for _, p := range ps {
			if p.Flow != "" {
				continue
			}
			if by[p.Queue] == nil {
				by[p.Queue] = &Queue{Name: p.Queue}
			}
			by[p.Queue].Paused = true
		}
	}
	st.Queues = []Queue{}
	for _, qu := range by {
		st.Queues = append(st.Queues, *qu)
	}
	slices.SortFunc(st.Queues, func(x, y Queue) int { return cmp.Compare(x.Name, y.Name) })
	return st, nil
}
