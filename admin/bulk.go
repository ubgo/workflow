package admin

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
)

// Bulk is the result of an operation on the runs a filter matches. One call
// reaches a limited number of them: Next, when it is set, says that more may
// follow. The same query with it as After goes on from there; the last answer
// has no Next.
type Bulk struct {
	Matched int  `json:"matched"`          // runs the filter matched, up to the query's Limit
	Changed int  `json:"changed"`          // runs the operation changed; 0 on a dry run
	Failed  int  `json:"failed,omitempty"` // runs that refused, such as one that ended just before
	DryRun  bool `json:"dryRun,omitempty"` // only counted: nothing was changed

	// Damaged is how many runs of the filter cannot be read. They are not in Matched,
	// and stay as they are. As in Page.Damaged, two calls may both count the same run.
	Damaged int `json:"damaged,omitempty"`

	Next workflow.RunID `json:"next,omitempty"` // the After of the next call; empty: this was the last
}

// CancelMatching cancels up to q.Limit runs the filter matches (0:
// DefaultLimit, at most MaxLimit) and answers in Bulk.Next where to go on when
// more may match. A filter without statuses matches the live runs (queued,
// running, waiting); a filter may also name changed runs, and refuses a status
// that has ended, since such a run cannot be cancelled and would only take a
// place in the limit. A dry run counts the same runs the real run would cancel.
// Runs that cannot be read stop no other: the counts then come with a
// *backend.DamagedError that names them. It lists the runs first and then cancels one
// after the other: a changed run that somebody repairs in between is cancelled all the
// same. Engine.CancelMatching judges each run at the moment of its cancel.
func (a *Admin) CancelMatching(ctx context.Context, q backend.RunQuery, dryRun bool) (Bulk, error) {
	return a.cancelMatching(ctx, q, dryRun, nil)
}

// cancelMatching is CancelMatching over the matching runs keep keeps (nil:
// all); a dry run counts the same runs.
func (a *Admin) cancelMatching(ctx context.Context, q backend.RunQuery, dryRun bool, keep func(backend.RunRow) bool) (Bulk, error) {
	if err := a.need(OpCancelMatching); err != nil {
		return Bulk{}, err
	}
	st, err := onlyStatuses(q.Statuses, cancellable, liveStatuses, "cancel")
	if err != nil {
		return Bulk{}, err
	}
	q.Statuses = st
	return a.each(ctx, q, dryRun, keep, func(id workflow.RunID) error {
		return a.eng.Cancel(ctx, workflow.RunRef{ID: id})
	})
}

// ResumeMatching resumes up to q.Limit failed or changed runs the filter
// matches, in pages as CancelMatching does. A filter without statuses matches
// both; any other status is refused. A dry run only counts them. Its errors are
// those of CancelMatching.
func (a *Admin) ResumeMatching(ctx context.Context, q backend.RunQuery, dryRun bool) (Bulk, error) {
	return a.resumeMatching(ctx, q, dryRun, nil)
}

// resumeMatching is ResumeMatching over the matching runs keep keeps (nil:
// all); a dry run counts the same runs.
func (a *Admin) resumeMatching(ctx context.Context, q backend.RunQuery, dryRun bool, keep func(backend.RunRow) bool) (Bulk, error) {
	if err := a.need(OpResumeMatching); err != nil {
		return Bulk{}, err
	}
	st, err := onlyStatuses(q.Statuses, resumable, resumable, "resume")
	if err != nil {
		return Bulk{}, err
	}
	q.Statuses = st
	return a.each(ctx, q, dryRun, keep, func(id workflow.RunID) error {
		return a.eng.Resume(ctx, workflow.RunRef{ID: id})
	})
}

var (
	// liveStatuses are the runs that have not stopped.
	liveStatuses = []workflow.RunStatus{workflow.StatusQueued, workflow.StatusRunning, workflow.StatusWaiting}
	// cancellable are the statuses a bulk cancel may name.
	cancellable = []workflow.RunStatus{workflow.StatusQueued, workflow.StatusRunning, workflow.StatusWaiting, workflow.StatusChanged}
	// resumable are the statuses a bulk resume may name.
	resumable = []workflow.RunStatus{workflow.StatusFailed, workflow.StatusChanged}
)

// onlyStatuses returns the filter's statuses, or def when it names none,
// and refuses a status outside allowed.
func onlyStatuses(in, allowed, def []workflow.RunStatus, op string) ([]workflow.RunStatus, error) {
	if len(in) == 0 {
		return slices.Clone(def), nil
	}
	for _, s := range in {
		if !slices.Contains(allowed, s) {
			return nil, fmt.Errorf("%w: a bulk %s cannot act on %s runs", workflow.ErrMisuse, op, s)
		}
	}
	return in, nil
}

// each lists up to q.Limit matching runs and, unless it is a dry run, calls
// do on each. Matched is the runs listed, Changed those do took, Failed the
// runs do refused on their own account (a run that moved on between the
// list and the call: not found, ended, a conflict). Any other error (ctx
// done, the backend unreachable, an error the library does not name)
// stops the loop: each returns it with the counts so far, since counting
// it against every remaining run would report an outage as refusals.
func (a *Admin) each(ctx context.Context, q backend.RunQuery, dryRun bool, keep func(backend.RunRow) bool, do func(workflow.RunID) error) (Bulk, error) {
	s, err := a.scan(ctx, q, limitOf(q.Limit), keep)
	if err != nil {
		return Bulk{}, err
	}
	ids := make([]workflow.RunID, len(s.rows))
	for i, row := range s.rows {
		ids[i] = row.ID
	}
	b := Bulk{Matched: len(ids), DryRun: true}
	if !dryRun {
		b, err = apply(ctx, ids, do)
	}
	b.Damaged = s.damaged.count()
	if err != nil {
		return b, err
	}
	if s.more {
		b.Next = s.last
	}
	return b, s.damaged.err()
}

// apply calls do on each id, counting as each describes.
func apply(ctx context.Context, ids []workflow.RunID, do func(workflow.RunID) error) (Bulk, error) {
	b := Bulk{Matched: len(ids)}
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return b, err
		}
		if err := do(id); err != nil {
			if !perRun(ctx, err) {
				return b, err
			}
			b.Failed++
			continue
		}
		b.Changed++
	}
	return b, nil
}

// perRun reports whether err refuses one run (it names the run's state or
// the request) rather than the whole loop: classify maps it to a client
// error, or it needs a row that cannot be read, and ctx is not done.
func perRun(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	if damaged := (*backend.DamagedError)(nil); errors.As(err, &damaged) {
		return true
	}
	status, _ := classify(err)
	return status < http.StatusInternalServerError
}
