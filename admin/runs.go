package admin

import (
	"context"
	"fmt"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// DefaultLimit is a page's size when a query names none; MaxLimit is the
// largest page.
const (
	DefaultLimit = 50
	MaxLimit     = 500
)

// Page is one page of runs.
type Page struct {
	Runs []Run          `json:"runs"`
	Next workflow.RunID `json:"next,omitempty"` // "": the last page
}

// Runs reads a page of runs.
func (a *Admin) Runs(ctx context.Context, q engine.RunQuery) (Page, error) {
	if err := a.need(OpRuns); err != nil {
		return Page{}, err
	}
	q.Limit = limitOf(q.Limit)
	p, err := a.eng.Query(ctx, q)
	if err != nil {
		return Page{}, err
	}
	out := Page{Runs: make([]Run, 0, len(p.Runs)), Next: p.Next}
	for _, row := range p.Runs {
		out.Runs = append(out.Runs, a.runOf(row))
	}
	return out, nil
}

// Failures reads a page of failed runs.
func (a *Admin) Failures(ctx context.Context, q engine.RunQuery) (Page, error) {
	q.Statuses = []workflow.RunStatus{workflow.StatusFailed}
	return a.Runs(ctx, q)
}

// Changed reads a page of changed runs: runs whose code no longer makes the
// calls their history saved. Each carries its error.
func (a *Admin) Changed(ctx context.Context, q engine.RunQuery) (Page, error) {
	q.Statuses = []workflow.RunStatus{workflow.StatusChanged}
	return a.Runs(ctx, q)
}

// limitOf is a page size within bounds.
func limitOf(n int) int {
	switch {
	case n <= 0:
		return DefaultLimit
	case n > MaxLimit:
		return MaxLimit
	}
	return n
}

// Run reads one run with its calls, when the backend can show them, and the
// advice for a changed or failed run.
func (a *Admin) Run(ctx context.Context, id workflow.RunID) (RunDetail, error) {
	if id == "" {
		return RunDetail{}, fmt.Errorf("%w: a run id is needed", workflow.ErrMisuse)
	}
	ref := workflow.RunRef{ID: id}
	row, err := a.eng.Get(ctx, ref)
	if err != nil {
		return RunDetail{}, err
	}
	d := RunDetail{Run: a.runOf(row)}
	if ok, _ := a.Supports(OpCalls); ok {
		v, err := a.eng.Export(ctx, ref)
		if err != nil {
			return RunDetail{}, err
		}
		a.history(&d, v)
	}
	if row.Status == workflow.StatusChanged || row.Status == workflow.StatusFailed {
		vs, err := a.eng.Versions(ctx)
		if err != nil {
			return RunDetail{}, err
		}
		d.Advice = adviceFor(d, vs, a.Features())
		if row.Status == workflow.StatusChanged {
			if child, ok := a.changedChild(ctx, d.Children); ok {
				d.Advice.Steps = append([]Step{childAdvice(child)}, d.Advice.Steps...)
			}
		}
	}
	return d, nil
}

// maxChildLookups bounds how many children Run reads to find a changed one.
const maxChildLookups = 50

// changedChild is a child of the run that stopped as changed, if any.
func (a *Admin) changedChild(ctx context.Context, cs []Child) (workflow.RunID, bool) {
	for i, c := range cs {
		if i == maxChildLookups {
			break
		}
		row, err := a.eng.Get(ctx, workflow.RunRef{ID: c.Run})
		if err == nil && row.Status == workflow.StatusChanged {
			return c.Run, true
		}
	}
	return "", false
}

// history fills a run's calls, attempts and children from its view.
func (a *Admin) history(d *RunDetail, v journal.View) {
	d.History = true
	recs := slices.Clone(v.Records)
	slices.SortStableFunc(recs, func(x, y journal.Record) int { return int(x.Seq - y.Seq) })
	for _, r := range recs {
		d.Calls = append(d.Calls, a.callOf(r, v.Inputs[r.Key]))
	}
	for _, r := range v.Untaken() {
		d.Untaken = append(d.Untaken, r.Key)
	}
	for _, at := range v.Attempts {
		d.Attempts = append(d.Attempts, Attempt{N: at.N, From: at.From, Status: at.Status, Ended: at.Ended})
	}
	for _, c := range v.Children {
		d.Children = append(d.Children, Child{Run: c.Run, Record: c.Record, Detached: c.Detached})
	}
	for _, s := range v.Past {
		p := Past{Attempt: s.Attempt, Generation: s.Generation, Continued: s.Continued, Calls: []Call{}}
		for _, r := range s.Records {
			p.Calls = append(p.Calls, a.callOf(r, nil))
		}
		d.Past = append(d.Past, p)
	}
	for _, r := range v.Page {
		d.Events = append(d.Events, a.callOf(r, nil))
	}
	if a.opt.payloads {
		d.Input = payload(v.StartInput)
	}
}
