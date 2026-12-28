package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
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
	r, err := ref(id)
	if err != nil {
		return err
	}
	if req.From == "" {
		return fmt.Errorf("%w: a reset needs the call to start from (or %s)", workflow.ErrMisuse, journal.FromStart)
	}
	return a.eng.Reset(ctx, r, req)
}

// ResetPlan is the preview of a reset: what runs again, what stays, and the
// effects that run again with nothing to dedupe them.
type ResetPlan struct {
	Requested string              `json:"requested"`
	From      string              `json:"from"`
	Why       string              `json:"why,omitempty"`
	Attempt   int                 `json:"attempt"`
	Again     []PlannedCall       `json:"again"`
	Kept      []string            `json:"kept"`
	Unsafe    map[string][]string `json:"unsafe,omitempty"`
	Notes     []string            `json:"notes,omitempty"`
	Unknown   []string            `json:"unknown,omitempty"`
	Raises    []string            `json:"raises,omitempty"`
}

// PlannedCall is one call a reset runs again.
type PlannedCall struct {
	Key           string         `json:"key"`
	Kind          journal.Kind   `json:"kind"`
	Action        string         `json:"action,omitempty"`
	NewKey        string         `json:"newKey,omitempty"`
	DependsOn     []string       `json:"dependsOn,omitempty"`
	Status        journal.Status `json:"status"`
	Unknown       bool           `json:"unknown,omitempty"`
	NoKey         bool           `json:"noKey,omitempty"` // sent again with nothing to dedupe it
	CompensatedBy []string       `json:"compensatedBy,omitempty"`
	EqualTo       []string       `json:"equalTo,omitempty"`
	Children      []Child        `json:"children,omitempty"`
	Ended         time.Time      `json:"ended,omitzero"`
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
	p, err := a.eng.PlanReset(ctx, r, req)
	if err != nil {
		return ResetPlan{}, err
	}
	out := ResetPlan{Requested: p.Requested, From: p.From, Why: p.Why, Attempt: p.Attempt, Kept: p.Kept, Unsafe: p.Unsafe,
		Notes: p.Notes, Unknown: p.Unknown, Raises: p.Raises, Again: []PlannedCall{}}
	if out.Kept == nil {
		out.Kept = []string{}
	}
	for _, c := range p.Again {
		pc := PlannedCall{Key: c.Key, Kind: c.Kind, Action: c.Action, NewKey: c.NewKey, DependsOn: c.DependsOn, Status: c.Status,
			Unknown: c.Unknown, NoKey: c.NoKey, CompensatedBy: c.CompensatedBy, EqualTo: c.EqualTo, Ended: c.Ended}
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

// Bulk is the result of an operation on every run a filter matches.
type Bulk struct {
	Matched int  `json:"matched"` // runs the filter matched (up to its limit)
	Changed int  `json:"changed"` // runs the operation changed; 0 on a dry run
	Failed  int  `json:"failed,omitempty"`
	DryRun  bool `json:"dryRun,omitempty"`
}

// CancelMatching cancels up to q.Limit runs the filter matches. A dry run
// only counts them.
func (a *Admin) CancelMatching(ctx context.Context, q engine.RunQuery, dryRun bool) (Bulk, error) {
	if err := a.need(OpCancelMatching); err != nil {
		return Bulk{}, err
	}
	q.Limit = limitOf(q.Limit)
	if dryRun {
		n, err := a.count(ctx, q)
		return Bulk{Matched: n, DryRun: true}, err
	}
	n, err := a.eng.CancelMatching(ctx, q)
	return Bulk{Matched: n, Changed: n}, err
}

// ResumeMatching resumes up to q.Limit failed or changed runs the filter
// matches. Statuses other than failed and changed are dropped from the
// filter. A dry run only counts them.
func (a *Admin) ResumeMatching(ctx context.Context, q engine.RunQuery, dryRun bool) (Bulk, error) {
	if err := a.need(OpResumeMatching); err != nil {
		return Bulk{}, err
	}
	q.Limit = limitOf(q.Limit)
	var st []workflow.RunStatus
	for _, s := range q.Statuses {
		if s == workflow.StatusFailed || s == workflow.StatusChanged {
			st = append(st, s)
		}
	}
	if len(st) == 0 {
		st = []workflow.RunStatus{workflow.StatusFailed, workflow.StatusChanged}
	}
	q.Statuses = st
	ids, err := a.matching(ctx, q)
	if err != nil {
		return Bulk{}, err
	}
	b := Bulk{Matched: len(ids), DryRun: dryRun}
	if dryRun {
		return b, nil
	}
	for _, id := range ids {
		if err := a.eng.Resume(ctx, workflow.RunRef{ID: id}); err != nil {
			b.Failed++
			continue
		}
		b.Changed++
	}
	return b, nil
}

// count counts up to q.Limit matching runs.
func (a *Admin) count(ctx context.Context, q engine.RunQuery) (int, error) {
	ids, err := a.matching(ctx, q)
	return len(ids), err
}

// matching lists up to q.Limit matching run ids, page by page.
func (a *Admin) matching(ctx context.Context, q engine.RunQuery) ([]workflow.RunID, error) {
	want := q.Limit
	var ids []workflow.RunID
	for len(ids) < want {
		q.Limit = want - len(ids)
		p, err := a.eng.Query(ctx, q)
		if err != nil {
			return nil, err
		}
		for _, r := range p.Runs {
			ids = append(ids, r.ID)
		}
		if p.Next == "" || len(p.Runs) == 0 {
			break
		}
		q.After = p.Next
	}
	return ids, nil
}

// Prune deletes up to n final runs (done or cancelled) that ended before the
// time, with their records.
func (a *Admin) Prune(ctx context.Context, before time.Time, n int) (int, error) {
	if err := a.need(OpPrune); err != nil {
		return 0, err
	}
	if before.IsZero() || n <= 0 {
		return 0, fmt.Errorf("%w: prune needs a time and a count", workflow.ErrMisuse)
	}
	return a.eng.Prune(ctx, before, n)
}
