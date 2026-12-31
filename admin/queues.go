package admin

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
)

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
