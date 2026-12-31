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
	Name    string `json:"name"`    // "" is the default queue
	Queued  int    `json:"queued"`  // due, and not taken by a worker yet
	Delayed int    `json:"delayed"` // queued to start later, or to be tried again later
	Running int    `json:"running"` // a worker has it now
	Waiting int    `json:"waiting"` // parked: for a signal, a child or a time
	Failed  int    `json:"failed"`  // stopped by an error, until an operator acts
	Changed int    `json:"changed"` // stopped because the code no longer fits, until an operator acts
	// OldestDue is the due time of the oldest of Queued: how long work waits.
	OldestDue time.Time `json:"oldestDue,omitzero"`
	Paused    bool      `json:"paused,omitempty"` // no worker takes a run from it
}

// QueueStats are the queues, and whether the count stopped at WithQueueScan.
type QueueStats struct {
	Queues    []Queue `json:"queues"`              // by name; those without a live run only when paused
	Scanned   int     `json:"scanned"`             // how many live runs were read
	Truncated bool    `json:"truncated,omitempty"` // more runs are left, so the numbers are too low
	Damaged   int     `json:"damaged,omitempty"`   // live runs that cannot be read, in no number above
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

// Queues counts the live runs of every queue, to see where work piles up. It
// reads the runs one by one, at most WithQueueScan of them: QueueStats.Truncated
// says when it stopped there. When some runs cannot be read it counts the others, and
// returns a *backend.DamagedRunsError that names them.
func (a *Admin) Queues(ctx context.Context) (QueueStats, error) {
	if err := a.need(OpQueues); err != nil {
		return QueueStats{}, err
	}
	by := queuesByName{}
	var damaged damagedRuns
	st, err := a.countQueues(ctx, by, &damaged)
	if err != nil {
		return QueueStats{}, err
	}
	st.Damaged = damaged.count()
	if err := a.markPaused(ctx, by); err != nil {
		return QueueStats{}, err
	}
	st.Queues = []Queue{}
	for _, qu := range by {
		st.Queues = append(st.Queues, *qu)
	}
	slices.SortFunc(st.Queues, func(x, y Queue) int { return cmp.Compare(x.Name, y.Name) })
	return st, damaged.err()
}

// queuesByName are the queues found so far.
type queuesByName map[string]*Queue

// queue is the queue of this name, a new one when it was not found before.
func (by queuesByName) queue(name string) *Queue {
	if by[name] == nil {
		by[name] = &Queue{Name: name}
	}
	return by[name]
}

// countQueues adds up to WithQueueScan live runs to the numbers of their
// queues, and says how many it read and whether more are left. Those that cannot be
// read go into damaged.
func (a *Admin) countQueues(ctx context.Context, by queuesByName, damaged *damagedRuns) (QueueStats, error) {
	now, err := a.eng.Backend().Now(ctx)
	if err != nil {
		return QueueStats{}, err
	}
	q := backend.RunQuery{Statuses: []workflow.RunStatus{workflow.StatusQueued, workflow.StatusRunning, workflow.StatusWaiting,
		workflow.StatusFailed, workflow.StatusChanged}}
	st := QueueStats{}
	for st.Scanned < a.opt.queueScan {
		q.Limit = min(MaxLimit, a.opt.queueScan-st.Scanned)
		p, err := a.eng.Query(ctx, q)
		if err = damaged.take(err); err != nil {
			return QueueStats{}, err
		}
		for _, r := range p.Runs {
			by.queue(r.Queue).count(r, now)
		}
		st.Scanned += len(p.Runs)
		if p.Next == "" || len(p.Runs) == 0 {
			return st, nil
		}
		q.After = p.Next
	}
	st.Truncated = true
	return st, nil
}

// markPaused marks the queues that are paused, those without a run too. A
// backend that cannot pause has none.
func (a *Admin) markPaused(ctx context.Context, by queuesByName) error {
	if ok, _ := a.Supports(OpPause); !ok {
		return nil
	}
	ps, err := a.eng.Paused(ctx)
	if err != nil {
		return err
	}
	for _, p := range ps {
		if p.Flow == "" {
			by.queue(p.Queue).Paused = true
		}
	}
	return nil
}
