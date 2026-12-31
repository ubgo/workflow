package sqlstore

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
)

// Lacked implements backend.NeedLister: the due runs that need something the
// caller does not have, by flow and need. It walks the claim index as a claim
// does (eachPart) and passes over the needs the caller has. Of every other part
// it reads the first entry, however many runs the part has, due or ended. It
// takes no lock.
func (b *Backend) Lacked(ctx context.Context, q backend.LackedQuery) ([]backend.LackedRuns, error) {
	type flowNeed struct{ flow, need string }
	oldest := map[flowNeed]backend.LackedRuns{}
	err := b.s.read(ctx, laneWork, func(x *sqlTx) error {
		return x.eachLacked(q, func(p claimPart, lacks []string) error {
			c, ok, err := x.firstDue(p, q.Before)
			if err != nil || !ok {
				return err
			}
			for _, n := range lacks {
				r := backend.LackedRuns{Flow: p.flow.name, Need: n, Run: workflow.RunID(c.id), OldestDue: fromNanos(c.at)}
				was, seen := oldest[flowNeed{r.Flow, n}]
				if !seen || cmp.Or(r.OldestDue.Compare(was.OldestDue), cmp.Compare(r.Run, was.Run)) < 0 {
					oldest[flowNeed{r.Flow, n}] = r
				}
			}
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	return slices.SortedFunc(maps.Values(oldest), func(x, y backend.LackedRuns) int {
		return cmp.Or(cmp.Compare(x.Flow, y.Flow), cmp.Compare(x.Need, y.Need))
	}), nil
}

// eachLacked calls fn with each queue, needs value, flow and rank whose runs need
// something the caller lacks, and with what that is.
func (x *sqlTx) eachLacked(q backend.LackedQuery, fn func(p claimPart, lacks []string) error) error {
	queues, err := x.distinct("queue", "", nil)
	if err != nil {
		return err
	}
	for _, queue := range queues {
		needs, err := x.distinct("needs", "queue = ?", []any{queue})
		if err != nil {
			return err
		}
		for _, nv := range needs {
			lacks := lackedNeeds(q.Holds, nv)
			if len(lacks) == 0 {
				continue
			}
			flows := slices.Compact(slices.Sorted(slices.Values(q.Flows)))
			if len(flows) == 0 {
				if flows, err = x.distinct("flow", "queue = ? AND needs = ?", []any{queue, nv}); err != nil {
					return err
				}
			}
			for _, f := range flows {
				p := claimPart{queue: queue, needs: nv, flow: servedFlow{name: f}}
				err := x.eachRank(p, func(p claimPart) (stop bool, err error) { return false, fn(p, lacks) })
				if err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// firstDue is the run of a part, of any pin, that is due longest, when that is
// since before or longer.
func (x *sqlTx) firstDue(p claimPart, before time.Time) (first candidate, ok bool, err error) {
	pins, err := x.distinctInt("pin", "queue = ? AND needs = ? AND flow = ? AND rank = ?", []any{p.queue, p.needs, p.flow.name, p.rank})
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
