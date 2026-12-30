package sqlstore

import (
	"cmp"
	"slices"

	"github.com/ubgo/workflow"
)

// An admission pass reads the waiting runs of a workflow in pages of
// WithFetchBatch, in admission order, until none is left that could start.
// A page that ended the pass would let one saturated key hide everyone
// else: with a backlog of 500 runs on key a, whose one slot is taken, a run
// of key b behind them would not be looked at until a's backlog was down
// to the last page, although b has room (admitView).

// unstoredKeyPages bounds the pages of a pass for a workflow with a
// ConcurrencyLimit without a Scope: the key values of its waiting runs are
// not stored, so nothing can be left out and every page is read and
// evaluated.
const unstoredKeyPages = 50

// maxLeftOut bounds how many waiting keys a page's query names. More are
// not lost: their runs are read and found waiting again.
const maxLeftOut = 200

// admitView is where one admission pass stands: the position it has read
// to, and the keys whose runs wait for the rest of the pass. Runs that
// would wait on exactly those keys are left out of the next pages: they
// cannot start, and they would keep nobody off a key that is not kept
// already, so the order and the fairness rule (limitPass.hold) are the
// same as if they had been read.
//
//ds:def id=sql-admitview-k7m2tq9x owner=@khanakia stability=stable
type admitView struct {
	wf workflow.Workflow
	// read says a page was read; prio and seq are the last position then.
	read      bool
	prio, seq int64
	// waits are the (bucket, rate_keys) of waiting runs, for a workflow
	// without ConcurrencyLimits: two runs alike in both fare alike.
	waits []waitKey
	// limits is the pass's view of ConcurrencyLimits; nil without any.
	limits *limitPass
}

// waitKey is what the fate of a run without ConcurrencyLimits depends on.
type waitKey struct{ bucket, rateKeys string }

// scopedOnly reports whether every key a waiting run of wf keeps from the
// runs behind it is in run_scopes.
func scopedOnly(wf workflow.Workflow) bool {
	return len(wf.ConcurrencyLimits) > 0 && wf.Concurrency == nil &&
		!slices.ContainsFunc(wf.ConcurrencyLimits, func(l workflow.ConcurrencyLimit) bool { return l.Scope == "" })
}

// maxPages is how many pages the pass may read; 0 is no bound.
func (v *admitView) maxPages() int {
	if len(v.wf.ConcurrencyLimits) > 0 && !scopedOnly(v.wf) {
		return unstoredKeyPages
	}
	return 0
}

// wait records that r waits for the rest of the pass.
func (v *admitView) wait(r *runRow) {
	k := waitKey{r.bucket, r.rateKeys}
	if len(v.wf.ConcurrencyLimits) == 0 && len(v.waits) < maxLeftOut && !slices.Contains(v.waits, k) {
		v.waits = append(v.waits, k)
	}
}

// where is the SQL condition on runs r of the next page, with its
// arguments; empty for the first page. A parked run waits for less than a
// new one: for the keys it gave back, and for no rate limit. So of the
// parked only those are left out that gave back every key.
func (v *admitView) where(parked bool) (string, []any) {
	if !v.read {
		return "", nil
	}
	q, args := " AND (r.priority < ? OR (r.priority = ? AND r.seq > ?))", []any{v.prio, v.prio, v.seq}
	if parked && slices.ContainsFunc(v.wf.ConcurrencyLimits, func(l workflow.ConcurrencyLimit) bool { return !l.Hold.WhileRunning() }) {
		return q, args
	}
	for _, w := range v.waits {
		if parked {
			break
		}
		q += " AND NOT (r.bucket = ? AND r.rate_keys = ?)"
		args = append(args, w.bucket, w.rateKeys)
	}
	if v.limits == nil || !scopedOnly(v.wf) {
		return q, args
	}
	// A run waits for sure when one of its keys is kept by an earlier one,
	// and keeps nothing new when each of its keys is kept or has no cap.
	kept, kargs := "", []any{}
	open, oargs := "", []any{}
	add := func(to *string, args *[]any, b limitBucket) {
		if *to != "" {
			*to += " OR "
		}
		*to += "(s.scope = ? AND s.lkey = ?)"
		*args = append(*args, v.wf.ConcurrencyLimits[b.lim].Scope, b.key)
	}
	n := 0
	for b := range v.limits.held {
		if n++; n > maxLeftOut {
			break
		}
		add(&kept, &kargs, b)
	}
	if kept == "" {
		return q, args
	}
	for b, most := range v.limits.caps {
		if most == workflow.NoCap {
			if n++; n > 2*maxLeftOut {
				break
			}
			add(&open, &oargs, b)
		}
	}
	any := kept
	if open != "" {
		any += " OR " + open
	}
	q += " AND NOT (EXISTS (SELECT 1 FROM {run_scopes} s WHERE s.run_id = r.id AND (" + kept + "))" +
		" AND (SELECT COUNT(*) FROM {run_scopes} s WHERE s.run_id = r.id AND (" + any + ")) >= ?)"
	args = append(args, kargs...)
	args = append(args, kargs...)
	args = append(args, oargs...)
	return q, append(args, len(v.wf.ConcurrencyLimits))
}

// next merges a page of waiting runs and one of parked runs into admission
// order, keeps the part both pages cover, and moves the view past it. More
// is false when nothing is left to read.
func (v *admitView) next(pending, parked []*runRow, page int) (runs []*runRow, more bool) {
	order := func(a, b *runRow) int {
		return cmp.Or(cmp.Compare(b.priority, a.priority), cmp.Compare(a.seq, b.seq))
	}
	var end *runRow
	for _, p := range [][]*runRow{pending, parked} {
		if len(p) >= page {
			if last := p[len(p)-1]; end == nil || order(last, end) < 0 {
				end = last
			}
		}
	}
	runs = slices.Concat(pending, parked)
	slices.SortStableFunc(runs, order)
	if end == nil {
		return runs, false
	}
	runs = slices.DeleteFunc(runs, func(r *runRow) bool { return order(r, end) > 0 })
	v.read, v.prio, v.seq = true, end.priority, end.seq
	return runs, true
}
