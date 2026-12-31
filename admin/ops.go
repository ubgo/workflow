package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// ref is a run named by its id; an empty id is misuse.
func ref(id workflow.RunID) (workflow.RunRef, error) {
	if id == "" {
		return workflow.RunRef{}, fmt.Errorf("%w: a run id is needed", workflow.ErrMisuse)
	}
	return workflow.RunRef{ID: id}, nil
}

// Cancel ends a run (a running one gets a cancel request).
func (a *Admin) Cancel(ctx context.Context, id workflow.RunID) error {
	r, err := ref(id)
	if err != nil {
		return err
	}
	return a.eng.Cancel(ctx, r)
}

// Resume makes a changed or failed run due again as it stands.
func (a *Admin) Resume(ctx context.Context, id workflow.RunID) error {
	r, err := ref(id)
	if err != nil {
		return err
	}
	return a.eng.Resume(ctx, r)
}

// Reset starts the run's next attempt from one call (journal.FromStart for
// the whole run, journal.FromBody for a plain job).
func (a *Admin) Reset(ctx context.Context, id workflow.RunID, req journal.ResetRequest) error {
	return a.ResetAt(ctx, id, req, RunAt{})
}

// RunAt is the attempt and generation a run was at (engine.RunAt in JSON
// form); zero fields are not checked.
type RunAt struct {
	Attempt    int `json:"attempt,omitempty"`
	Generation int `json:"generation,omitempty"`
}

// ResetAt is Reset of a run that must still be at the attempt and
// generation at (as a preview read them; a zero field is not checked):
// otherwise engine.ErrMovedOn and nothing changes. The engine checks it
// under the operator lease, so nothing moves the run between the check and
// the reset's write.
func (a *Admin) ResetAt(ctx context.Context, id workflow.RunID, req journal.ResetRequest, at RunAt) error {
	r, err := ref(id)
	if err != nil {
		return err
	}
	if req.From == "" {
		return fmt.Errorf("%w: a reset needs the call to start from (or %s)", workflow.ErrMisuse, journal.FromStart)
	}
	return a.eng.ResetAt(ctx, r, req, engine.RunAt(at))
}

// ResetPlan is the preview of a reset: what runs again, what stays, and the
// effects that run again with nothing to dedupe them.
type ResetPlan struct {
	// Run is the attempt and generation the run was at when the plan was
	// read: send it with the reset (ResetAt) so a run that moved on since
	// is refused.
	Run     RunAt         `json:"run"`
	From    string        `json:"from"`
	Attempt int           `json:"attempt"`
	Again   []PlannedCall `json:"again"`
	Kept    []string      `json:"kept"`
	Notes   []string      `json:"notes,omitempty"`
	// NotesHidden is how many notes are left out, since the plan read a run the
	// caller may not see and they may name its calls (set by the API).
	NotesHidden int      `json:"notesHidden,omitempty"`
	Unknown     []string `json:"unknown,omitempty"` // calls of older attempts whose outcome nobody knows
	Raises      []string `json:"raises,omitempty"`  // identities whose decline count the reset raises
	// Effects are all that the run, the runs above it and those below did, when
	// it gave something back; EffectsHidden is how many more are of runs the
	// caller may not see (set by the API).
	Effects       []Effect `json:"effects,omitempty"`
	EffectsHidden int      `json:"effectsHidden,omitempty"`

	read []workflow.RunID // the other runs the plan was worked out from
}

// PlannedCall is one call a reset runs again.
type PlannedCall struct {
	Key       string         `json:"key"`
	Kind      journal.Kind   `json:"kind"`
	Action    string         `json:"action,omitempty"`
	NewKey    string         `json:"newKey,omitempty"`
	DependsOn []string       `json:"dependsOn,omitempty"`
	Status    journal.Status `json:"status"`
	Unknown   bool           `json:"unknown,omitempty"`
	NoKey     bool           `json:"noKey,omitempty"` // sent again with nothing to dedupe it
	EqualTo   []string       `json:"equalTo,omitempty"`
	Signal    string         `json:"signal,omitempty"` // the kept signal a wait would take now
	Children  []Child        `json:"children,omitempty"`
	Ended     time.Time      `json:"ended,omitzero"`
}

// PlanReset previews a reset and changes nothing.
func (a *Admin) PlanReset(ctx context.Context, id workflow.RunID, req journal.ResetRequest) (ResetPlan, error) {
	if err := a.need(OpPlanReset); err != nil {
		return ResetPlan{}, err
	}
	r, err := ref(id)
	if err != nil {
		return ResetPlan{}, err
	}
	if req.From == "" {
		return ResetPlan{}, fmt.Errorf("%w: a reset needs the call to start from (or %s)", workflow.ErrMisuse, journal.FromStart)
	}
	row, err := a.eng.Get(ctx, r)
	if err != nil {
		return ResetPlan{}, err
	}
	p, err := a.eng.PlanReset(ctx, r, req)
	if err != nil {
		return ResetPlan{}, err
	}
	out := ResetPlan{Run: RunAt{Attempt: row.Attempt, Generation: row.Generation}, From: p.From, Attempt: p.Attempt, Kept: p.Kept,
		Notes: p.Notes, Unknown: p.Unknown, Raises: p.Raises, Again: []PlannedCall{}, Effects: effectsOf(p.Effects), read: p.Read}
	if out.Kept == nil {
		out.Kept = []string{}
	}
	for _, c := range p.Again {
		pc := PlannedCall{Key: c.Key, Kind: c.Kind, Action: c.Action, NewKey: c.NewKey, DependsOn: c.DependsOn, Status: c.Status,
			Unknown: c.Unknown, NoKey: c.NoKey, EqualTo: c.EqualTo, Signal: c.Signal, Ended: c.Ended}
		for _, ch := range c.Children {
			pc.Children = append(pc.Children, Child{Run: ch.Run, Record: ch.Record, Detached: ch.Detached})
		}
		out.Again = append(out.Again, pc)
	}
	return out, nil
}

// Move pins a run that has not ended to another version.
func (a *Admin) Move(ctx context.Context, id workflow.RunID, version int) error {
	if err := a.need(OpMove); err != nil {
		return err
	}
	r, err := ref(id)
	if err != nil {
		return err
	}
	if version < 1 {
		return fmt.Errorf("%w: a version is 1 or more", workflow.ErrMisuse)
	}
	return a.eng.Move(ctx, r, version)
}

// Send delivers a signal to a run. value is the signal's JSON; deliveryID,
// when set, makes a second send with the same id a no-op.
func (a *Admin) Send(ctx context.Context, id workflow.RunID, signal string, value json.RawMessage, deliveryID string) error {
	r, err := ref(id)
	if err != nil {
		return err
	}
	if signal == "" {
		return fmt.Errorf("%w: a signal name is needed", workflow.ErrMisuse)
	}
	if len(value) == 0 {
		value = json.RawMessage("null")
	}
	var b bytes.Buffer
	if err := json.Compact(&b, value); err != nil {
		return fmt.Errorf("%w: the signal's value is not JSON", workflow.ErrMisuse)
	}
	return a.eng.Deliver(ctx, r, workflow.Delivery{Signal: signal, Payload: b.Bytes(), ID: deliveryID})
}

// Bulk is the result of an operation on the runs a filter matches. One call
// reaches a limited number of them: Next, when it is set, says that more may
// follow. The same query with it as After goes on from there; the last answer
// has no Next.
type Bulk struct {
	Matched int  `json:"matched"` // runs the filter matched, up to the query's Limit
	Changed int  `json:"changed"` // runs the operation changed; 0 on a dry run
	Failed  int  `json:"failed,omitempty"`
	DryRun  bool `json:"dryRun,omitempty"`

	Next workflow.RunID `json:"next,omitempty"` // the After of the next call; empty: this was the last
}

// CancelMatching cancels up to q.Limit runs the filter matches (0:
// DefaultLimit, at most MaxLimit) and answers in Bulk.Next where to go on when
// more may match. A filter without statuses matches the live runs (queued,
// running, waiting); a filter may also name changed runs, and refuses a status
// that has ended, since such a run cannot be cancelled and would only take a
// place in the limit. A dry run counts the same runs the real run would cancel.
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
// matches, in pages as CancelMatching does. A filter without statuses matches both; any other status is
// refused. A dry run only counts them.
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
		if b, err = apply(ctx, ids, do); err != nil {
			return b, err
		}
	}
	if s.more {
		b.Next = s.last
	}
	return b, nil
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
// error, and ctx is not done.
func perRun(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	status, _ := classify(err)
	return status < http.StatusInternalServerError
}

// MaxPrune bounds how many runs one Prune may delete.
const MaxPrune = 10000

// Prune deletes up to n final runs (done or cancelled) that ended before the
// time, with their records.
func (a *Admin) Prune(ctx context.Context, before time.Time, n int) (int, error) {
	if err := a.need(OpPrune); err != nil {
		return 0, err
	}
	if before.IsZero() || n <= 0 {
		return 0, fmt.Errorf("%w: prune needs a time and a count", workflow.ErrMisuse)
	}
	if n > MaxPrune {
		return 0, fmt.Errorf("%w: prune deletes at most %d runs a call", workflow.ErrMisuse, MaxPrune)
	}
	return a.eng.Prune(ctx, before, n)
}

// MaxPruneCheck is the default bound on the runs a checked prune may find
// ended before its time: each one is checked against the caller, and the
// prune is refused above it (pick an earlier time). Runs that ended after
// the time are never read (backend.RunQuery.EndedBefore). WithPruneBound
// changes it.
const MaxPruneCheck = MaxPrune

// PruneMargin is how far in the past a checked prune's time must be, by the
// backend's clock (the one that stamps a run's end): a run that ends after
// the check ends later than that, so the engine's prune cannot reach a run
// the check did not see.
const PruneMargin = time.Minute

// errPruneHidden refuses a prune that would remove a run the caller may
// not see; it names none.
var errPruneHidden = errors.New("prune would remove runs you may not see: pick an earlier time, or ask someone who may see them")

// errPruneTooMany refuses a checked prune with more candidates than its
// bound.
var errPruneTooMany = errors.New("prune refused")

// pruneChecked is Prune for a caller keep scopes. The engine prunes by time
// and count, not by run, so the runs the engine may remove (done or
// cancelled, ended before the time: EndedBefore) are read first, and the
// prune is refused, naming none, when one is a run keep leaves out. A row
// the query should not have returned (no end time, or not before the time)
// means the backend broke the EndedBefore contract: the prune fails closed.
// A run with no end time is never a candidate and the engine never prunes
// one. A dry run counts the runs it may remove (up to n) and removes
// nothing. The time must be at least PruneMargin before the backend's
// clock.
func (a *Admin) pruneChecked(ctx context.Context, before time.Time, n int, dryRun bool, bound int, keep func(backend.RunRow) bool) (Bulk, error) {
	if err := a.need(OpPrune); err != nil {
		return Bulk{}, err
	}
	if before.IsZero() || n <= 0 {
		return Bulk{}, fmt.Errorf("%w: prune needs a time and a count", workflow.ErrMisuse)
	}
	if n > MaxPrune {
		return Bulk{}, fmt.Errorf("%w: prune deletes at most %d runs a call", workflow.ErrMisuse, MaxPrune)
	}
	now, err := a.eng.Backend().Now(ctx)
	if err != nil {
		return Bulk{}, err
	}
	if before.After(now.Add(-PruneMargin)) {
		return Bulk{}, fmt.Errorf("%w: prune needs a time at least %s in the past", workflow.ErrMisuse, PruneMargin)
	}
	q := backend.RunQuery{Statuses: []workflow.RunStatus{workflow.StatusDone, workflow.StatusCancelled}, EndedBefore: before, Limit: MaxLimit}
	matched := 0
	for {
		p, err := a.eng.Query(ctx, q)
		if err != nil {
			return Bulk{}, err
		}
		for _, row := range p.Runs {
			if row.Ended.IsZero() || !row.Ended.Before(before) {
				return Bulk{}, fmt.Errorf("admin: the backend returned run %s outside RunQuery.EndedBefore; nothing pruned", row.ID)
			}
			if matched++; matched > bound {
				return Bulk{}, fmt.Errorf("%w: more than %d runs ended before this time: pick an earlier time", errPruneTooMany, bound)
			}
			if !keep(row) {
				return Bulk{}, errPruneHidden
			}
		}
		if p.Next == "" || len(p.Runs) == 0 {
			break
		}
		q.After = p.Next
	}
	if dryRun {
		return Bulk{Matched: min(matched, n), DryRun: true}, nil
	}
	pruned, err := a.eng.Prune(ctx, before, n)
	return Bulk{Matched: min(matched, n), Changed: pruned}, err
}
