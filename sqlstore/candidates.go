package sqlstore

import (
	"cmp"
	"errors"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
)

// candidates reads up to n due runs a claim may take, by priority, then
// due time, from the claim index (queue, needs, flow, rank, pin, claim_at):
// claim_at is NULL for every run that is not due by its state, is paused or
// waits for a limit slot (C5). The claim walks the index one part at a
// time: the queues it serves (all of them, one probe each, when it names
// none), in each the needs values the worker holds (one probe each; a value
// it does not hold is never read), in each the flows it serves (a flow it
// does not serve is never read), in each the ranks (one probe each), in
// each the pins a body here runs (servedPins), and reads one range of due
// rows per part. A row that is not due (running
// under a lease, delayed, ended), or due for a flow this worker does not
// run, is never scanned, so a claim costs the same with a million of them
// as with none (6.9); a due run at a pin no body here runs is never read
// either. The parts' rows are merged by rank, due time and id.
func (b *Backend) candidates(x *sqlTx, req backend.ClaimRequest, now time.Time, n int) ([]workflow.RunID, error) {
	s := b.s
	queues := slices.Clone(req.Queues)
	if len(queues) == 0 {
		var err error
		if queues, err = x.distinct("queue", "", nil); err != nil {
			return nil, err
		}
	}
	slices.Sort(queues)
	queues = slices.Compact(queues)
	flows := servedFlows(req)
	rng := s.sql("SELECT id, claim_at FROM " + s.name(tblRuns) + " WHERE queue = ? AND needs = ? AND flow = ? AND rank = ? AND pin = ? AND claim_at <= ?" +
		" ORDER BY claim_at, id LIMIT ?")
	var got []candidate
	for _, q := range queues {
		needs, err := x.distinct("needs", "queue = ?", []any{q})
		if err != nil {
			return nil, err
		}
		for _, nv := range needs {
			if !holdsNeeds(req.Holds, nv) {
				continue
			}
			for _, f := range flows {
				ranks, err := x.distinctInt("rank", "queue = ? AND needs = ? AND flow = ?", []any{q, nv, f.name})
				if err != nil {
					return nil, err
				}
				for _, r := range ranks {
					if better(got, r) >= n { // every later rank of this part comes after n runs already read
						break
					}
					pins, err := x.servedPins(q, nv, f, r)
					if err != nil {
						return nil, err
					}
					for _, p := range pins {
						rows, err := x.tx.QueryContext(x.ctx, rng, q, nv, f.name, r, p, nanos(now), n)
						if err != nil {
							return nil, err
						}
						for rows.Next() {
							c := candidate{rank: r}
							if err := rows.Scan(&c.id, &c.at); err != nil {
								_ = rows.Close()
								return nil, err
							}
							got = append(got, c)
						}
						if err := errors.Join(rows.Err(), rows.Close()); err != nil {
							return nil, err
						}
					}
				}
			}
		}
	}
	slices.SortFunc(got, candidate.compare)
	out := make([]workflow.RunID, 0, min(n, len(got)))
	for _, c := range got[:min(n, len(got))] {
		out = append(out, workflow.RunID(c.id))
	}
	return out, nil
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
	return distinctOf[string](x, col, cond, args)
}

// distinctInt is distinct for an integer column.
func (x *sqlTx) distinctInt(col, cond string, args []any) ([]int64, error) {
	return distinctOf[int64](x, col, cond, args)
}

// distinctOf walks an index from one value of col to the next: one statement
// that probes it once per value (a loose index scan), however many rows each
// value has.
func distinctOf[T any](x *sqlTx, col, cond string, args []any) ([]T, error) {
	s := x.s
	from := " FROM " + s.name(tblRuns) + " WHERE "
	if cond != "" {
		from += cond + " AND "
	}
	first := strings.TrimSuffix(strings.TrimSuffix(from, " AND "), " WHERE ")
	q := s.sql("WITH RECURSIVE d(v) AS (SELECT * FROM (SELECT " + col + first + " ORDER BY " + col + " LIMIT 1) a UNION ALL SELECT (SELECT " + col + from + col + " > d.v ORDER BY " + col +
		" LIMIT 1) FROM d WHERE d.v IS NOT NULL) SELECT v FROM d WHERE v IS NOT NULL ORDER BY v")
	rows, err := x.tx.QueryContext(x.ctx, q, slices.Concat(args, args)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []T
	for rows.Next() {
		var v T
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// servedFlow is one flow a claim serves and the condition "a body of this
// worker runs the run's pin" for it (backend.ServedFlow.Body, journal.Takes).
type servedFlow struct {
	name   string
	exact  []int64    // pins a body runs as they are
	ranges [][2]int64 // [from, to): pins a body upgrades (UpgradeFrom)
}

// servedPins lists the pins of one part of the claim index (queue, needs
// value, flow, rank) that a body of this worker runs: each exact pin, and
// the pins present in each upgrade range, one probe each. A pin no body
// here runs is never read, so due runs of a version this worker does not
// serve cost nothing however many there are (6.9).
func (x *sqlTx) servedPins(q, needs string, f servedFlow, rank int64) ([]int64, error) {
	pins := slices.Clone(f.exact)
	for _, r := range f.ranges {
		in, err := x.distinctInt("pin", "queue = ? AND needs = ? AND flow = ? AND rank = ? AND pin >= ? AND pin < ?", []any{q, needs, f.name, rank, r[0], r[1]})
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
	names := make([]string, 0, len(req.Flows))
	for name := range req.Flows {
		names = append(names, name)
	}
	sort.Strings(names)
	var out []servedFlow
	for _, name := range names {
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
