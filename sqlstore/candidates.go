package sqlstore

import (
	"cmp"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
)

// candidates reads up to n due runs a claim may take, by priority, then due time,
// then id. It walks the claim index one part at a time and reads one range of due
// rows of each ("A claim costs the same whatever the table's size", claim.go).
func (x *sqlTx) candidates(req backend.ClaimRequest, now time.Time, n int) ([]workflow.RunID, error) {
	var got []candidate
	err := x.eachPart(req, func(p claimPart) (stop bool, err error) {
		if better(got, p.rank) >= n { // every later rank of this flow comes after n runs already read
			return true, nil
		}
		pins, err := x.servedPins(p)
		if err != nil {
			return false, err
		}
		for _, pin := range pins {
			due, err := x.dueIn(p, pin, now, n)
			if err != nil {
				return false, err
			}
			got = append(got, due...)
		}
		return false, nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(got, candidate.compare)
	out := make([]workflow.RunID, 0, min(n, len(got)))
	for _, c := range got[:min(n, len(got))] {
		out = append(out, workflow.RunID(c.id))
	}
	return out, nil
}

// claimPart is one part of the claim index: the runs of one flow, in one queue,
// with one needs value and one rank. Their pins are ranges within it.
type claimPart struct {
	queue, needs string
	flow         servedFlow
	rank         int64
}

// eachPart calls fn with each part of the claim index the request may take runs
// of, the ranks of a flow in order; stop passes over the later ranks of that flow.
// A queue, a needs value or a flow the worker does not serve is never read, and neither
// is a paused one: SetPaused takes a while to mark its runs, or may have been cut off.
func (x *sqlTx) eachPart(req backend.ClaimRequest, fn func(claimPart) (stop bool, err error)) error {
	queues := slices.Clone(req.Queues)
	if len(queues) == 0 { // it names none: it serves all
		var err error
		if queues, err = x.distinct("queue", claimable, nil); err != nil {
			return err
		}
	}
	pausedQueues, pausedFlows, err := x.pausesNow()
	if err != nil {
		return err
	}
	slices.Sort(queues)
	queues = slices.DeleteFunc(slices.Compact(queues), func(q string) bool { return pausedQueues[q] })
	flows := slices.DeleteFunc(servedFlows(req), func(f servedFlow) bool { return pausedFlows[f.name] })
	for _, q := range queues {
		needs, err := x.distinct("needs", claimable+" AND queue = ?", []any{q})
		if err != nil {
			return err
		}
		for _, nv := range needs {
			if !holdsNeeds(req.Holds, nv) {
				continue
			}
			for _, f := range flows {
				if err := x.eachRank(claimPart{queue: q, needs: nv, flow: f}, fn); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// eachRank is eachPart for the ranks of p's flow in p's queue.
func (x *sqlTx) eachRank(p claimPart, fn func(claimPart) (stop bool, err error)) error {
	cond, args := claimable+" AND queue = ? AND needs = ? AND flow = ?", []any{p.queue, p.needs, p.flow.name}
	for {
		ranks, err := distinctOf[int64](x, "rank", cond, args, ranksRead)
		if err != nil {
			return err
		}
		for _, p.rank = range ranks {
			if stop, err := fn(p); err != nil || stop {
				return err
			}
		}
		if len(ranks) < ranksRead {
			return nil
		}
		if len(args) == 3 {
			cond, args = cond+" AND rank > ?", append(args, 0)
		}
		args[3] = p.rank
	}
}

// ranksRead is how many priorities of a flow eachRank lists in one statement: more
// than most apps use, and few enough that a claim that stops early did not list many.
const ranksRead = 16

// claimable is the condition of the claim index: the runs that are due now or at some
// time. It has no others, so a statement without the condition cannot use it, and an
// ended run costs a claim nothing, whatever queue, needs value or priority it had.
const claimable = "claim_at IS NOT NULL"

// dueIn reads the first n due runs of one pin of a part.
func (x *sqlTx) dueIn(p claimPart, pin int64, now time.Time, n int) ([]candidate, error) {
	const q = `SELECT id, claim_at FROM {runs}
	WHERE queue = ? AND needs = ? AND flow = ? AND rank = ? AND pin = ? AND claim_at <= ?
	ORDER BY claim_at, id
	LIMIT ?`
	return queryAll(x, func(sc scanner) (candidate, error) {
		c := candidate{rank: p.rank}
		err := sc.Scan(&c.id, &c.at)
		return c, err
	}, q, p.queue, p.needs, p.flow.name, p.rank, pin, nanos(now), n)
}

// candidate is one due row a part of the claim index gave.
type candidate struct {
	id   string
	rank int64
	at   int64
}

// compare is the order runs are claimed in.
func (c candidate) compare(d candidate) int {
	return cmp.Or(cmp.Compare(c.rank, d.rank), cmp.Compare(c.at, d.at), strings.Compare(c.id, d.id))
}

// better counts the rows already read whose rank comes before r.
func better(got []candidate, r int64) int {
	n := 0
	for _, c := range got {
		if c.rank < r {
			n++
		}
	}
	return n
}

// distinct lists the distinct values of the text column col among the run
// rows that match cond, in order.
func (x *sqlTx) distinct(col, cond string, args []any) ([]string, error) {
	return distinctOf[string](x, col, cond, args, 0)
}

// distinctInt is distinct for an integer column.
func (x *sqlTx) distinctInt(col, cond string, args []any) ([]int64, error) {
	return distinctOf[int64](x, col, cond, args, 0)
}

// distinctOf walks an index from one value of col to the next: one statement that
// probes it once for each value, however many rows the value has. It stops at the
// first most values; 0 is all.
func distinctOf[T any](x *sqlTx, col, cond string, args []any, most int) ([]T, error) {
	first, next := "", "WHERE "
	if cond != "" {
		first, next = "WHERE "+cond, "WHERE "+cond+" AND "
	}
	args = slices.Concat(args, args)
	names, one, count, stop := "v", "", "", ""
	if most > 0 {
		names, one, count, stop = "v, n", ", 1", ", d.n + 1", " AND d.n < ?"
		args = append(args, most)
	}
	q := `WITH RECURSIVE d(` + names + `) AS (
		SELECT * FROM (SELECT ` + col + one + ` FROM {runs} ` + first + ` ORDER BY ` + col + ` LIMIT 1) a
		UNION ALL
		SELECT (SELECT ` + col + ` FROM {runs} ` + next + col + ` > d.v ORDER BY ` + col + ` LIMIT 1)` + count + `
		FROM d
		WHERE d.v IS NOT NULL` + stop + `
	)
	SELECT v FROM d WHERE v IS NOT NULL ORDER BY v`
	return queryAll(x, scanOne[T], q, args...)
}

// servedFlow is one flow a claim serves, and the pins a body of this worker runs: the
// rule of backend.ServedFlow.Body as ranges of an index.
type servedFlow struct {
	name   string
	exact  []int64    // pins a body runs as they are
	ranges [][2]int64 // [from, to): pins a body upgrades
}

// servedPins lists the pins of a part that a body of this worker runs: each exact
// pin, and the pins present in each upgrade range, one probe each. Due runs of a
// version this worker does not serve are never read, however many there are.
func (x *sqlTx) servedPins(p claimPart) ([]int64, error) {
	const cond = claimable + " AND queue = ? AND needs = ? AND flow = ? AND rank = ? AND pin >= ? AND pin < ?"
	pins := slices.Clone(p.flow.exact)
	for _, r := range p.flow.ranges {
		in, err := x.distinctInt("pin", cond, []any{p.queue, p.needs, p.flow.name, p.rank, r[0], r[1]})
		if err != nil {
			return nil, err
		}
		pins = append(pins, in...)
	}
	slices.Sort(pins)
	return slices.Compact(pins), nil
}

// servedFlows lists the flows a claim serves, by name, with the pins each
// runs; a flow with no version is left out.
func servedFlows(req backend.ClaimRequest) []servedFlow {
	var out []servedFlow
	for _, name := range slices.Sorted(maps.Keys(req.Flows)) {
		f := servedFlow{name: name}
		for _, v := range req.Flows[name].Versions {
			f.exact = append(f.exact, int64(v.Version))
			if v.UpgradeFrom > 0 && v.UpgradeFrom < v.Version {
				f.ranges = append(f.ranges, [2]int64{int64(v.UpgradeFrom), int64(v.Version)})
			}
		}
		if len(f.exact) > 0 {
			out = append(out, f)
		}
	}
	return out
}
