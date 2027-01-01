package sqlstore

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
)

// lackedRanks is how many priorities of one flow, in one queue and with one needs
// value, Lacked looks at, the highest first. Most apps have a few, but one may take
// a time or an amount for it: then each run that is due, delayed or running has a rank
// of its own, and each costs two statements or more.
const lackedRanks = 200

// Lacked implements backend.NeedLister: the due runs that need something the
// caller does not have, by flow and need. It walks the claim index as a claim
// does and passes over the needs the caller has. Of every other part
// it reads the first entry, however many runs the part has. It
// takes no lock.
//
// Its answer is partial when a flow has more than 200 priorities in one queue and with
// one needs value, or when half the time to ctx's deadline is used: the rest is for its
// caller.
func (b *Backend) Lacked(ctx context.Context, q backend.LackedQuery) (backend.LackedPage, error) {
	type flowNeed struct{ flow, need string }
	oldest := map[flowNeed]backend.LackedRuns{}
	// On SQLite no statement ends with ctx (Store.whole), so the walk asks ctx itself.
	w := lackedWalk{q: q, ended: ctx.Err, late: halfUsed(ctx)}
	w.found = func(flow, need string, c candidate) {
		r := backend.LackedRuns{Flow: flow, Need: need, Run: workflow.RunID(c.id), OldestDue: fromNanos(c.at)}
		was, seen := oldest[flowNeed{flow, need}]
		if !seen || cmp.Or(r.OldestDue.Compare(was.OldestDue), cmp.Compare(r.Run, was.Run)) < 0 {
			oldest[flowNeed{flow, need}] = r
		}
	}
	err := b.s.read(ctx, laneWork, func(x *sqlTx) error { return w.walk(x) })
	if err != nil && !errors.Is(err, errLate) {
		return backend.LackedPage{}, err
	}
	return backend.LackedPage{Partial: w.partial || err != nil, Runs: slices.SortedFunc(maps.Values(oldest), func(x, y backend.LackedRuns) int {
		return cmp.Or(cmp.Compare(x.Flow, y.Flow), cmp.Compare(x.Need, y.Need))
	})}, nil
}

// errLate stops a walk whose caller needs the rest of its time.
var errLate = errors.New("sqlstore: the walk has used its time")

// halfUsed returns a function that says whether half the time there is now to the
// deadline of ctx is used; without a deadline it never is.
func halfUsed(ctx context.Context) func() bool {
	end, ok := ctx.Deadline()
	if !ok {
		return func() bool { return false }
	}
	half := time.Now().Add(time.Until(end) / 2)
	return func() bool { return time.Now().After(half) }
}

// lackedWalk is one walk of Lacked.
type lackedWalk struct {
	q       backend.LackedQuery
	ended   func() error // the error of the caller's ctx once it has ended
	late    func() bool
	found   func(flow, need string, c candidate)
	paused  map[string]bool // the flows that are paused
	partial bool            // it passed over some priorities
}

// goOn is asked before each part: an error ends the walk.
func (w *lackedWalk) goOn() error {
	if err := w.ended(); err != nil {
		return err
	}
	if w.late() {
		return errLate
	}
	return nil
}

// walk looks at each queue and needs value whose runs need something the caller
// lacks.
func (w *lackedWalk) walk(x *sqlTx) error {
	pausedQueues, pausedFlows, err := x.pausesNow() // their runs may not be marked yet
	if err != nil {
		return err
	}
	w.paused = pausedFlows
	queues, err := x.distinct("queue", claimable, nil)
	if err != nil {
		return err
	}
	for _, queue := range queues {
		if pausedQueues[queue] {
			continue
		}
		needs, err := x.distinct("needs", claimable+" AND queue = ?", []any{queue})
		if err != nil {
			return err
		}
		for _, nv := range needs {
			lacks := lackedNeeds(w.q.Holds, nv)
			if len(lacks) == 0 {
				continue
			}
			if err := w.goOn(); err != nil {
				return err
			}
			if err := w.eachFlow(x, queue, nv, lacks); err != nil {
				return err
			}
		}
	}
	return nil
}

// eachFlow looks at the flows of a queue whose runs have one needs value.
func (w *lackedWalk) eachFlow(x *sqlTx, queue, needs string, lacks []string) (err error) {
	flows := slices.Compact(slices.Sorted(slices.Values(w.q.Flows)))
	if len(flows) == 0 {
		if flows, err = x.distinct("flow", claimable+" AND queue = ? AND needs = ?", []any{queue, needs}); err != nil {
			return err
		}
	}
	for _, f := range flows {
		if w.paused[f] {
			continue
		}
		if err := w.goOn(); err != nil {
			return err
		}
		ranks, _, err := x.distinctInt(f, "rank", claimable+" AND queue = ? AND needs = ? AND flow = ?", []any{queue, needs, f}, lackedRanks+1)
		if err != nil {
			return err
		}
		if len(ranks) > lackedRanks {
			ranks, w.partial = ranks[:lackedRanks], true
		}
		for _, r := range ranks {
			if err := w.goOn(); err != nil {
				return err
			}
			c, ok, err := x.firstDue(claimPart{queue: queue, needs: needs, flow: servedFlow{name: f}, rank: r}, w.q.Before)
			if err != nil {
				return err
			}
			for _, n := range lacks {
				if ok {
					w.found(f, n, c)
				}
			}
		}
	}
	return nil
}

// firstDue is the run of a part, of any pin, that is due longest, when that is
// since before or longer.
func (x *sqlTx) firstDue(p claimPart, before time.Time) (first candidate, ok bool, err error) {
	const cond = claimable + " AND queue = ? AND needs = ? AND flow = ? AND rank = ?"
	pins, _, err := x.distinctInt(p.flow.name, "pin", cond, []any{p.queue, p.needs, p.flow.name, p.rank}, 0)
	if err != nil {
		return candidate{}, false, err
	}
	for _, pin := range pins {
		due, err := x.dueIn(p, pin, before, 1)
		if err != nil {
			return candidate{}, false, err
		}
		if len(due) == 1 && (!ok || due[0].compare(first) < 0) {
			first, ok = due[0], true
		}
	}
	return first, ok, nil
}

// lackedNeeds are the lines of a needs value (needsOf) that holds says no to: none
// exactly when holdsNeeds says yes to the value.
func lackedNeeds(holds func(need string) bool, needs string) (lacks []string) {
	if needs == "" {
		return nil
	}
	for _, n := range strings.Split(needs, "\n") {
		if !holdsNeeds(holds, n) {
			lacks = append(lacks, n)
		}
	}
	return lacks
}
