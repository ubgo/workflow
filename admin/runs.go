package admin

import (
	"context"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
)

// DefaultLimit is a page's size when a query names none; MaxLimit is the
// largest page.
const (
	DefaultLimit = 50
	MaxLimit     = 500
)

// Page is one page of runs.
type Page struct {
	Runs []Run          `json:"runs"`           // never nil; it can be empty while Next is set
	Next workflow.RunID `json:"next,omitempty"` // "": the last page
}

// Runs reads a page of the runs that q matches. To go on, call it again with
// Page.Next as q.After. A q.Limit of 0 is DefaultLimit, and no page is longer
// than MaxLimit.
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
