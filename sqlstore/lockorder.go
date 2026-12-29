package sqlstore

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// The lock order (design 6.5, "One lock order"). A write that touches
// several runs of one tree locks them bottom-up: a run's live descendants
// first, the deepest first and by id within a depth; then each run's group
// rows, after its children and before the run (the parts by group and part,
// then the group rows); then the run; then its parent's group rows in the
// same order; then its parent. A child's end already goes that way (the
// child, its part, the group row when it fills the part, the parent), so only
// the writes that go down the tree lock ahead: a cancel, a settle that ends
// the run or continues it as new, a reset and a resume lock the live subtree
// before the run, so a cancel of a parent and the end of its child never wait
// on each other in opposite orders. Rows outside the tree (limit rows and the waiters a
// freed slot wakes, flow and node rows) are written after the tree's rows.
// A child start that finds the child there locks the child's live subtree and
// the child before the parent too (lockChildren). A reset also locks the ended
// children it asks about (planReads).
// A child start and a settle also ask about runs they do not change, below a
// parent that is locked by then: a replaced child and all below it, a sibling.
// Those they read without a lock (sqlTx.peeks).
// A prune never waits for a run (presence) or its group rows (groupsFree). SQLite runs one writer at a
// time and locks nothing here.

// errRelock says a settle found, after its run's lock, that it goes down
// the tree (a cancel was asked after it looked) without the subtree locked
// first. The transaction runs again and locks it in order this time.
var errRelock = errors.New("sqlstore: the run's subtree must be locked first")

// relockError says a write changed runs it had read without a lock
// (sqlTx.peeks). It runs again and locks them first.
type relockError struct{ ids []journal.RunID }

func (e *relockError) Error() string {
	return fmt.Sprintf("sqlstore: %d runs below must be locked first", len(e.ids))
}

// lockChunk bounds the ids of one locking statement.
const lockChunk = 500

// lockTree locks root's live subtree in the lock order, everything below
// root; root itself is locked next by the caller's Run. The walk goes down
// through every live run but a running one, whose cancel is only a
// request; root is walked even when it runs, since its own end cancels its
// children. It reports whether root has live children.
func (x *sqlTx) lockTree(root journal.RunID) (bool, error) { return x.lockTrees(nil, root) }

// lockTrees is lockTree of several roots, level by level, so it takes one
// order with a lock of the tree they are all in. asked are runs below them to
// lock as well though they ended, each at its depth.
func (x *sqlTx) lockTrees(asked []journal.RunID, roots ...journal.RunID) (bool, error) {
	s := x.s
	if !s.pg() || x.readOnly || len(roots) == 0 {
		return false, nil
	}
	top := make([]string, len(roots))
	seen := map[string]bool{}
	for i, id := range roots {
		top[i], seen[string(id)] = string(id), true
	}
	x.trees = append(x.trees, roots...)
	levels := map[int][]string{0: top}
	walked := map[int][]string{0: top} // the runs whose children the walk read
	deepest := 0
	below, err := x.byParent(asked)
	if err != nil {
		return false, err
	}
	for len(levels[deepest]) > 0 {
		var ids, down []string
		err := x.eachChild(walked[deepest], func(id, status string) {
			if seen[id] {
				return
			}
			seen[id] = true
			ids = append(ids, id)
			if status != string(journal.RunRunning) {
				down = append(down, id)
			}
		})
		if err != nil {
			return false, err
		}
		for _, p := range levels[deepest] { // a running one too: what it has ended below it is asked about as well
			for _, id := range below[p] {
				if !seen[id] {
					seen[id] = true
					ids, down = append(ids, id), append(down, id)
				}
			}
		}
		if len(ids) == 0 {
			break
		}
		deepest++
		levels[deepest], walked[deepest] = ids, down
	}
	if deepest == 0 {
		return false, nil
	}
	return true, x.lockLevels(levels, walked)
}

// lockLevels locks runs in the lock order, by their depth from 1 on; walked[d]
// are the runs at depth d whose children are among those at d+1. Depth 0 is the
// caller's to lock.
func (x *sqlTx) lockLevels(levels, walked map[int][]string) error {
	s := x.s
	if !s.pg() {
		return nil
	}
	g, gp := s.name(tblGroups), s.name(tblGroupParts)
	for d := len(levels) - 1; d >= 1; d-- {
		if err := x.lockRuns(runIDs(levels[d])); err != nil {
			return err
		}
		// The group rows of the runs one level up, whose children these are:
		// the parts, then the groups.
		if err := x.lockIDs("SELECT p.parent FROM "+gp+" p JOIN "+g+" g ON g.parent = p.parent AND g.grp_hash = p.grp_hash WHERE p.parent IN (%s) AND g.closed = 0"+
			" ORDER BY p.parent, p.grp_hash, p.part"+s.forUpdate()+" OF p", walked[d-1]); err != nil {
			return err
		}
		if err := x.lockIDs("SELECT parent FROM "+g+" WHERE parent IN (%s) AND closed = 0 ORDER BY parent, grp_hash"+s.forUpdate(), walked[d-1]); err != nil {
			return err
		}
	}
	return nil
}

// byParent is each of the runs under the run it is a child of.
func (x *sqlTx) byParent(ids []journal.RunID) (map[string][]string, error) {
	out := map[string][]string{}
	for part := range slices.Chunk(ids, lockChunk) {
		args := make([]any, len(part))
		for i, id := range part {
			args[i] = string(id)
		}
		rows, err := x.tx.QueryContext(x.ctx, x.s.sql("SELECT id, parent FROM "+x.s.name(tblRuns)+" WHERE id IN ("+marks(len(part))+") AND parent IS NOT NULL"), args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id, parent string
			if err := rows.Scan(&id, &parent); err != nil {
				_ = rows.Close()
				return nil, err
			}
			out[parent] = append(out[parent], id)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// eachChild calls fn with every live child of parents. It is one statement
// per level of the tree whose parents are parameters, not one recursive
// statement: joined to the recursion, the planner guesses a run's children
// from the average over the table, and once one parent has most of the runs
// it reads the whole table for every run that ends, children or none.
func (x *sqlTx) eachChild(parents []string, fn func(id, status string)) error {
	for part := range slices.Chunk(parents, lockChunk) {
		args := make([]any, len(part))
		for i, id := range part {
			args[i] = id
		}
		rows, err := x.tx.QueryContext(x.ctx, x.s.sql("SELECT id, status FROM "+x.s.name(tblRuns)+" WHERE parent IN ("+
			strings.TrimSuffix(strings.Repeat("?, ", len(part)), ", ")+") AND status NOT IN ('done', 'cancelled') AND pruned = 0"), args...)
		if err != nil {
			return err
		}
		for rows.Next() {
			var id, status string
			if err := rows.Scan(&id, &status); err != nil {
				_ = rows.Close()
				return err
			}
			fn(id, status)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
	}
	return nil
}

// lockFirst locks runs of any depths in one walk of the lock order: trees each
// with its live subtree, alone without. One after the other would not do: the
// second tree has runs deeper than the first one's root. It counts depth from the
// root of the whole tree, so two such writes, and a cancel from above, agree.
func (x *sqlTx) lockFirst(trees, alone []journal.RunID) error {
	if !x.s.pg() || len(trees)+len(alone) == 0 {
		return nil
	}
	depth, err := x.depths(slices.Concat(trees, alone))
	if err != nil {
		return err
	}
	top, last := slices.Min(slices.Collect(maps.Values(depth))), slices.Max(slices.Collect(maps.Values(depth)))
	walks := map[string]bool{}
	for _, id := range trees {
		walks[string(id)] = true
	}
	given := map[int][]string{} // by depth below top, from 1 on
	for id, d := range depth {
		given[d-top+1] = append(given[d-top+1], id)
	}
	levels, walked, above := map[int][]string{0: nil}, map[int][]string{}, map[int][]string{}
	for d := 1; ; d++ {
		ids, down := given[d], []string{}
		for _, id := range ids {
			if walks[id] {
				down = append(down, id)
			}
		}
		err := x.eachChild(walked[d-1], func(id, status string) {
			if _, ok := depth[id]; ok {
				if !walks[id] && status != string(journal.RunRunning) { // one alone that is also below a tree
					down = append(down, id)
				}
				return
			}
			ids = append(ids, id)
			if status != string(journal.RunRunning) {
				down = append(down, id)
			}
		})
		if err != nil {
			return err
		}
		if len(ids) == 0 && d > last-top+1 {
			break
		}
		levels[d], walked[d] = ids, down
		above[d] = append(slices.Clone(down), given[d]...) // whose group rows come after the runs below
	}
	return x.lockLevels(levels, above)
}

// depths is how many runs are above each of the runs.
func (x *sqlTx) depths(ids []journal.RunID) (map[string]int, error) {
	depth := map[string]int{}
	at := map[string][]string{} // an ancestor: the runs whose walk up is there
	for _, id := range ids {
		depth[string(id)], at[string(id)] = 0, []string{string(id)}
	}
	for len(at) > 0 {
		above, err := x.byParent(runIDs(slices.Collect(maps.Keys(at))))
		if err != nil {
			return nil, err
		}
		next := map[string][]string{}
		for parent, kids := range above {
			for _, kid := range kids {
				for _, id := range at[kid] {
					depth[id]++
					next[parent] = append(next[parent], id)
				}
			}
		}
		at = next
	}
	return depth, nil
}

// lockRuns locks runs, by id.
func (x *sqlTx) lockRuns(ids []journal.RunID) error {
	if !x.s.pg() || len(ids) == 0 {
		return nil
	}
	names := make([]string, len(ids))
	for i, id := range ids {
		names[i], x.locked[id] = string(id), true
	}
	return x.lockIDs("SELECT id FROM "+x.s.name(tblRuns)+" WHERE id IN (%s) ORDER BY id"+x.s.forUpdate(), names)
}

func runIDs(ids []string) []journal.RunID {
	out := make([]journal.RunID, len(ids))
	for i, id := range ids {
		out[i] = journal.RunID(id)
	}
	return out
}

// lockIDs runs a locking select over ids, sorted, in chunks; q holds one
// %s for the placeholder list.
func (x *sqlTx) lockIDs(q string, ids []string) error {
	ids = slices.Clone(ids)
	slices.Sort(ids)
	for len(ids) > 0 {
		n := min(lockChunk, len(ids))
		part := ids[:n]
		ids = ids[n:]
		marks := make([]string, len(part))
		args := make([]any, len(part))
		for i, id := range part {
			marks[i], args[i] = "?", id
		}
		rows, err := x.tx.QueryContext(x.ctx, x.s.sql(strings.Replace(q, "%s", strings.Join(marks, ", "), 1)), args...)
		if err != nil {
			return err
		}
		for rows.Next() {
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if err := rows.Err(); err != nil {
			return err
		}
	}
	return nil
}

// lockChildren locks ahead for the starts of children whose keys name runs: a
// start again, refused or not, cancels what the child's last attempt left
// below it, and every child start writes the parent. So the live subtrees come
// first, then the children, and the journal then locks the parent. Keys that
// name no run, as all of a first Spawn, cost one read.
func (x *sqlTx) lockChildren(runs []engine.NewRun) error {
	if !x.s.pg() {
		return nil
	}
	var hashes, kids []string
	for _, nr := range runs {
		if nr.Parent != nil && nr.Key != "" {
			hashes = append(hashes, hashKey(nr.Flow, nr.Key))
		}
	}
	for part := range slices.Chunk(hashes, lockChunk) {
		args := make([]any, len(part))
		for i, h := range part {
			args[i] = h
		}
		ids, err := x.strings("SELECT id FROM "+x.s.name(tblRuns)+" WHERE key_hash IN ("+marks(len(part))+") AND pruned = 0", args...)
		if err != nil {
			return err
		}
		kids = append(kids, ids...)
	}
	roots := make([]journal.RunID, len(kids))
	for i, id := range kids {
		roots[i] = journal.RunID(id)
	}
	if _, err := x.lockTrees(nil, roots...); err != nil {
		return err
	}
	return x.lockRuns(roots)
}

// lockDown locks root's subtree, then root, in the lock order, and returns
// root as it is now (nil when there is none). asked: see lockTrees.
func (x *sqlTx) lockDown(root journal.RunID, asked ...journal.RunID) (*journal.RunState, error) {
	if _, err := x.lockTrees(asked, root); err != nil {
		return nil, err
	}
	return x.Run(root)
}

// lockParentGroup locks the part and the group row a child's end goes to,
// after the child and before its parent: a reset or a resume of a child takes its
// end back from the group, and the journal reads the parent before the
// group there.
func (x *sqlTx) lockParentGroup(st *journal.RunState) error {
	if !x.s.pg() || x.readOnly || st == nil || st.Parent == nil || st.Parent.Size == 0 || st.Parent.Each {
		return nil
	}
	g, err := x.group(st.Parent.Run, st.Parent.Address)
	if err == nil {
		err = x.lockPart(g, st.Parent.Index)
	}
	if err == nil {
		err = x.lockGroup(&g)
	}
	if errors.Is(err, journal.ErrNotFound) {
		return nil // its ends live in the parent: the parent's lock covers them
	}
	return err
}

// goesDown reports whether a settlement ends its run or starts its next
// generation, so the journal cancels the run's live children in it: done,
// cancelled, a next generation, or any settle of a run with a cancel asked.
func goesDown(s journal.Settlement, cancelAsked bool) bool {
	return s.Continue != nil || cancelAsked || s.Status == journal.RunDone || s.Status == journal.RunCancelled
}
