package admin

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
)

// Pause stops claims of a queue or a flow.
func (a *Admin) Pause(ctx context.Context, t engine.PauseTarget) error {
	if err := a.pauseTarget(t); err != nil {
		return err
	}
	return a.eng.Pause(ctx, t)
}

// Unpause lets claims of a paused queue or flow go on.
func (a *Admin) Unpause(ctx context.Context, t engine.PauseTarget) error {
	if err := a.pauseTarget(t); err != nil {
		return err
	}
	return a.eng.Unpause(ctx, t)
}

// pauseTarget refuses a target that names neither or both.
func (a *Admin) pauseTarget(t engine.PauseTarget) error {
	if err := a.need(OpPause); err != nil {
		return err
	}
	if (t.Queue == "") == (t.Flow == "") {
		return fmt.Errorf("%w: a pause names a queue or a flow", workflow.ErrMisuse)
	}
	return nil
}

// Pausing is a paused queue or flow.
type Pausing struct {
	Queue string `json:"queue,omitempty"`
	Flow  string `json:"flow,omitempty"`
}

// Paused lists the paused queues and flows.
func (a *Admin) Paused(ctx context.Context) ([]Pausing, error) {
	if err := a.need(OpPause); err != nil {
		return nil, err
	}
	ts, err := a.eng.Paused(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]Pausing, 0, len(ts))
	for _, t := range ts {
		out = append(out, Pausing{Queue: t.Queue, Flow: t.Flow})
	}
	return out, nil
}

// Queue is the live runs of one queue ("" is the default queue).
type Queue struct {
	Name    string `json:"name"`
	Queued  int    `json:"queued"`
	Running int    `json:"running"`
	Waiting int    `json:"waiting"`
	Failed  int    `json:"failed"`
	Changed int    `json:"changed"`
	// OldestDue is the due time of its oldest queued run: how long work waits.
	OldestDue time.Time `json:"oldestDue,omitzero"`
	Paused    bool      `json:"paused,omitempty"`
}

// QueueStats are the queues, and whether the count stopped at QueueScan.
type QueueStats struct {
	Queues    []Queue `json:"queues"`
	Scanned   int     `json:"scanned"`
	Truncated bool    `json:"truncated,omitempty"`
}

// Queues counts the live runs of every queue, reading at most QueueScan runs.
func (a *Admin) Queues(ctx context.Context) (QueueStats, error) {
	if err := a.need(OpQueues); err != nil {
		return QueueStats{}, err
	}
	q := engine.RunQuery{Statuses: []workflow.RunStatus{workflow.StatusQueued, workflow.StatusRunning, workflow.StatusWaiting,
		workflow.StatusFailed, workflow.StatusChanged}, Limit: MaxLimit}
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
			switch r.Status {
			case workflow.StatusQueued:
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
			if p.Queue == "" {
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
	slices.SortFunc(st.Queues, func(x, y Queue) int {
		switch {
		case x.Name < y.Name:
			return -1
		case x.Name > y.Name:
			return 1
		}
		return 0
	})
	return st, nil
}
