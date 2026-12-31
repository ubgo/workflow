package admin

import (
	"context"
	"fmt"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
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
func (a *Admin) Runs(ctx context.Context, q backend.RunQuery) (Page, error) {
	if err := a.need(OpRuns); err != nil {
		return Page{}, err
	}
	s, err := a.scan(ctx, q, limitOf(q.Limit), nil)
	if err != nil {
		return Page{}, err
	}
	out := Page{Runs: make([]Run, 0, len(s.rows))}
	for _, row := range s.rows {
		out.Runs = append(out.Runs, a.runOf(row))
	}
	if s.more {
		out.Next = s.last
	}
	return out, nil
}

// MaxScan bounds the rows one list or bulk action reads when a filter
// (the caller's visibility) leaves rows out: past it, a list answers the
// rows kept so far with a cursor to go on (a page may then be short, or
// empty with a next), and so does a bulk action, which acts on those rows.
const MaxScan = 1000

// scanned is what scan read: the rows kept, the last row read and whether
// rows may follow it.
type scanned struct {
	rows []backend.RunRow
	last workflow.RunID
	more bool
}

// scan reads the runs q matches, after q.After, until want rows are kept
// (keep nil keeps every row), MaxScan rows are read, or none are left.
func (a *Admin) scan(ctx context.Context, q backend.RunQuery, want int, keep func(backend.RunRow) bool) (scanned, error) {
	var s scanned
	read := 0
	for {
		q.Limit = min(want, MaxScan-read)
		p, err := a.eng.Query(ctx, q)
		if err != nil {
			return s, err
		}
		for i, row := range p.Runs {
			read++
			s.last = row.ID
			if keep == nil || keep(row) {
				s.rows = append(s.rows, row)
			}
			if len(s.rows) == want || read >= MaxScan {
				s.more = i < len(p.Runs)-1 || p.Next != ""
				return s, nil
			}
		}
		if p.Next == "" || len(p.Runs) == 0 {
			return s, nil
		}
		q.After = p.Next
	}
}

// Failures reads a page of failed runs.
func (a *Admin) Failures(ctx context.Context, q backend.RunQuery) (Page, error) {
	q.Statuses = []workflow.RunStatus{workflow.StatusFailed}
	return a.Runs(ctx, q)
}

// Changed reads a page of changed runs: runs whose code no longer makes the
// calls their history saved. Each carries its error.
func (a *Admin) Changed(ctx context.Context, q backend.RunQuery) (Page, error) {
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

// MaxPast bounds the ended attempts and generations a run detail shows.
const MaxPast = 20

// CallPage is the page of a run's calls a detail shows: From is the index
// of the first call (in the order they were saved), Limit how many;
// 0: DefaultLimit, at most MaxLimit.
type CallPage struct {
	From  int
	Limit int
}

// Run reads one run with the first page of its calls, when the backend can
// show them, the advice for a changed or failed run, who holds the full limit a
// queued run waits for, and the running calls a cancel waits for.
func (a *Admin) Run(ctx context.Context, id workflow.RunID) (RunDetail, error) {
	return a.RunWith(ctx, id, CallPage{})
}

// RunWith is Run with a page of the run's calls. RunDetail.CallsTotal is
// how many it has and CallsNext the From of the next page, 0 when none. A
// later page (From > 0) carries the run and that page of calls only: no
// children, past attempts, events, advice, limit or cancel wait.
func (a *Admin) RunWith(ctx context.Context, id workflow.RunID, page CallPage) (RunDetail, error) {
	if page.From < 0 {
		return RunDetail{}, fmt.Errorf("%w: a call page starts at 0 or later", workflow.ErrMisuse)
	}
	if id == "" {
		return RunDetail{}, fmt.Errorf("%w: a run id is needed", workflow.ErrMisuse)
	}
	ref := workflow.RunRef{ID: id}
	row, err := a.eng.Get(ctx, ref)
	if err != nil {
		return RunDetail{}, err
	}
	d := RunDetail{Run: a.runOf(row)}
	if row.Status == workflow.StatusFailed && row.Err != nil {
		d.failed = row.Err.Call
	}
	if ok, _ := a.Supports(OpCalls); ok {
		v, err := history.Read(ctx, a.eng.Backend(), ref)
		if err != nil {
			return RunDetail{}, err
		}
		a.history(&d, v, page)
	}
	if page.From > 0 {
		return d, nil // a later page carries the row and its calls only
	}
	if d.CancelWait, err = a.cancelWait(ctx, row, d.History, d.running); err != nil {
		return RunDetail{}, err
	}
	if d.Limit, err = a.limitWait(ctx, row); err != nil {
		return RunDetail{}, err
	}
	if row.Status == workflow.StatusChanged || row.Status == workflow.StatusFailed {
		vs, err := a.eng.Versions(ctx)
		if err != nil {
			return RunDetail{}, err
		}
		d.Advice = adviceFor(d, vs, a.Features())
		if row.Status == workflow.StatusChanged {
			if child, ok := a.changedChild(ctx, d.Children); ok {
				d.Advice.Steps = append([]Step{childAdvice(child, d.unsettled())}, d.Advice.Steps...)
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
func (a *Admin) history(d *RunDetail, v journal.View, page CallPage) {
	d.History = true
	d.Job = !slices.ContainsFunc(v.Records, journal.Record.RunsOrWaits)
	d.BodyUnknown = d.Job && v.Status.Stopped() && v.BodyEnd == journal.BodyUnknown
	recs := slices.Clone(v.Records)
	slices.SortStableFunc(recs, func(x, y journal.Record) int { return int(x.Seq - y.Seq) })
	d.CallsTotal = len(recs)
	for _, r := range recs {
		if inFlight(r) {
			d.running = append(d.running, r.Key)
		}
		if r.Compensates != "" && (r.Status == journal.StatusDone || r.Unknown()) {
			d.undos = append(d.undos, r)
			d.failedLater = false
		}
		if d.failed != "" && r.Key == d.failed {
			d.failedLater = !slices.ContainsFunc(d.undos, journal.Record.Unknown)
		}
	}
	from := min(page.From, len(recs))
	to := min(from+limitOf(page.Limit), len(recs))
	d.CallsFrom = from
	if to < len(recs) {
		d.CallsNext = to
	}
	for _, r := range recs[from:to] {
		d.Calls = append(d.Calls, a.callOf(r, v.Inputs[r.Key]))
	}
	if page.From > 0 {
		return
	}
	for _, r := range v.Untaken() {
		d.Untaken = append(d.Untaken, r.Key)
	}
	for _, at := range v.Attempts {
		d.Attempts = append(d.Attempts, Attempt{N: at.N, From: at.From, Status: at.Status, Ended: at.Ended})
	}
	d.ChildrenTotal = len(v.Children)
	for _, c := range v.Children[:min(len(v.Children), MaxLimit)] {
		d.Children = append(d.Children, Child{Run: c.Run, Record: c.Record, Detached: c.Detached})
	}
	// The newest MaxPast attempts and generations, each with its first
	// DefaultLimit calls.
	d.PastTotal = len(v.Past)
	for _, s := range v.Past[max(0, len(v.Past)-MaxPast):] {
		p := Past{Attempt: s.Attempt, Generation: s.Generation, Continued: s.Continued, Calls: []Call{}, CallsTotal: len(s.Records)}
		for _, r := range s.Records[:min(len(s.Records), DefaultLimit)] {
			p.Calls = append(p.Calls, a.callOf(r, nil))
		}
		d.Past = append(d.Past, p)
	}
	// The newest DefaultLimit events.
	d.EventsTotal = len(v.Page)
	for _, r := range v.Page[max(0, len(v.Page)-DefaultLimit):] {
		d.Events = append(d.Events, a.callOf(r, nil))
	}
	if a.opt.payloads {
		d.Input = payload(v.StartInput)
	}
}
