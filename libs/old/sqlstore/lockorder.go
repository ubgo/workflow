package sqlstore

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// The lock order. A write that makes a run, or makes a stopped one live again, first
// takes the pause locks of its flow and its queue (pauses.go), before it locks a row: a
// pause holds such a lock while it writes its own row. A write that finds out late that
// it makes another run live, a parent that had stopped for its child, asks for the locks
// without a wait, and runs again with them first when it does not get them (pausedFor). A
// pause marks the runs it covers after that, and needs no order: it waits for a run only
// while it holds no other. Then a write that touches several runs of one tree locks them
// from the bottom up:
//
//  1. a run's live descendants, the deepest first and by id within a depth;
//  2. the run's group rows: the parts by group and part, then the groups;
//  3. the run;
//  4. its parent's group rows, in the same order;
//  5. its parent.
//
// The end of a child goes that way by itself. A write that goes down the tree locks
// the live subtree ahead: a cancel, a settle that ends the run or continues it as
// new, a reset and a resume. A start of a child that is there already locks that
// child and what lives below it before the parent (lockChildren). So a cancel of a
// parent and the end of its child never wait for each other.
//
// Rows outside the tree come after it: limits and the waiters a free slot wakes,
// flows and nodes. Runs a write only asks about are read without a lock (lockset.go).
// A prune never waits for a run or its groups (lockNoWait). SQLite has one writer at
// a time and locks nothing here.

// relockError ends a try of a write whose locks were not enough. The next try
// locks what it names first (Store.again): pauses are pause locks; ids are runs to
// lock with what is live below them, for the write changes them; moved are runs to
// lock alone, for another write changed them after this one had read them without a lock.
type relockError struct {
	pauses     []string
	ids, moved []journal.RunID
}

func (e *relockError) Error() string {
	return fmt.Sprintf("sqlstore: %d pauses and %d runs must be locked first", len(e.pauses), len(e.ids)+len(e.moved))
}

// lockChunk bounds the ids of one locking statement.
const lockChunk = 500

// lockTree locks root's live subtree in the lock order, everything below
// root; root itself is locked next by the caller's Run. The walk goes down
// through every live run but a running one, whose cancel is only a
// request; root is walked even when it runs, since its own end cancels its
// children. It reports whether root has live children.
func (x *sqlTx) lockTree(root journal.RunID) (bool, error) { return x.lockTrees(root) }

// lockTrees is lockTree of several roots, level by level, so it takes one
// order with a lock of the tree they are all in.
func (x *sqlTx) lockTrees(roots ...journal.RunID) (bool, error) {
	s := x.s
	if !s.pg() || x.readOnly || len(roots) == 0 {
		return false, nil
	}
	top := make([]string, len(roots))
	seen := map[string]bool{}
	for i, id := range roots {
		top[i], seen[string(id)] = string(id), true
	}
	x.locks.trees = append(x.locks.trees, roots...)
	levels := map[int][]string{0: top}
	walked := map[int][]string{0: top} // the runs whose children the walk read
	deepest := 0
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

// lockPartsSQL and lockGroupsSQL lock the open groups of the parents %s stands for:
// their parts, and then the groups.
const (
	lockPartsSQL = `SELECT p.parent
	FROM {group_parts} p
	JOIN {groups} g ON g.parent = p.parent AND g.grp_hash = p.grp_hash
	WHERE p.parent IN (%s) AND g.closed = 0
	ORDER BY p.parent, p.grp_hash, p.part
	FOR UPDATE OF p`
	lockGroupsSQL = `SELECT parent
	FROM {groups}
	WHERE parent IN (%s) AND closed = 0
	ORDER BY parent, grp_hash
	FOR UPDATE`
)

// lockLevels locks runs in the lock order, by their depth from 1 on; walked[d]
// are the runs at depth d whose children are among those at d+1. Depth 0 is the
// caller's to lock.
func (x *sqlTx) lockLevels(levels, walked map[int][]string) error {
	if !x.s.pg() {
		return nil
	}
	for d := len(levels) - 1; d >= 1; d-- {
		if err := x.lockRuns(runIDs(levels[d])); err != nil {
			return err
		}
		// Next the groups these runs are in: those of the runs one level up.
		if err := x.lockIDs(lockPartsSQL, walked[d-1]); err != nil {
			return err
		}
		if err := x.lockIDs(lockGroupsSQL, walked[d-1]); err != nil {
			return err
		}
	}
	return nil
}

// byParent is each of the runs under the run it is a child of.
func (x *sqlTx) byParent(ids []journal.RunID) (map[string][]string, error) {
	out := map[string][]string{}
	err := inChunks(ids, func(in string, args []any) error {
		runs, err := queryAll(x, scanTwo, "SELECT id, parent FROM {runs} WHERE id IN ("+in+") AND parent IS NOT NULL", args...)
		for _, r := range runs {
			id, parent := r[0], r[1]
			out[parent] = append(out[parent], id)
		}
		return err
	})
	return out, err
}

// askedBy are the runs whose calls wait for one of ids to end (journal.RunState.AskedBy).
// They are read before the locks are taken, so one that asks a moment later is missed, and
// then locked late: that may end in a deadlock, which the database breaks, and the write runs
// again. SQLite has one lock for all, and needs none of this.
func (x *sqlTx) askedBy(ids []journal.RunID) (asked []journal.RunID, err error) {
	if !x.s.pg() {
		return nil, nil
	}
	err = inChunks(ids, func(in string, args []any) error {
		q := "SELECT id, state FROM {runs} WHERE id IN (" + in + ") AND position(CAST(? AS bytea) in state) > 0"
		states, err := queryAll(x, scanTwo, q, append(args, []byte(`"askedBy":`))...)
		for _, r := range states {
			if c, err := decode([]byte(r[1])); err == nil { // Run says what is wrong with one that does not
				asked = append(asked, c.State.AskedBy...)
			}
		}
		return err
	})
	return asked, err
}

// eachChild calls fn with every live child of parents. It is one statement
// per level of the tree whose parents are parameters, not one recursive
// statement: joined to the recursion, the planner guesses a run's children
// from the average over the table, and once one parent has most of the runs
// it reads the whole table for every run that ends, children or none.
func (x *sqlTx) eachChild(parents []string, fn func(id, status string)) error {
	return inChunks(parents, func(in string, args []any) error {
		q := "SELECT id, status FROM {runs} WHERE parent IN (" + in + ") AND status NOT IN " + endedStatuses + " AND pruned = 0"
		children, err := queryAll(x, scanTwo, q, args...)
		for _, c := range children {
			fn(c[0], c[1])
		}
		return err
	})
}

// scanTwo reads the two text columns of a row.
func scanTwo(sc scanner) (v [2]string, err error) {
	err = sc.Scan(&v[0], &v[1])
	return v, err
}

// lockFirst locks runs of any depths in one walk of the lock order: trees each
// with its live subtree, alone without. One after the other would not do: the
// second tree has runs deeper than the first one's root. It counts depth from the
// root of the whole tree, so two such writes, and a cancel from above, agree.
func (x *sqlTx) lockFirst(trees, alone []journal.RunID) error {
	if !x.s.pg() || len(trees)+len(alone) == 0 {
		return nil
	}
	x.locks.trees = slices.Clone(trees)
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
		names[i], x.locks.locked[id] = string(id), true
	}
	return x.lockIDs("SELECT id FROM {runs} WHERE id IN (%s) ORDER BY id"+x.s.forUpdate(), names)
}

// notLocked are those of the runs that no walk of this write locked.
func (x *sqlTx) notLocked(ids []journal.RunID) (late []journal.RunID) {
	if !x.s.pg() {
		return nil
	}
	for _, id := range ids {
		if !x.locks.locked[id] {
			late = append(late, id)
		}
	}
	return late
}

// lockIDs runs a locking select over ids, sorted, in chunks; q holds one
// %s for the placeholder list.
func (x *sqlTx) lockIDs(q string, ids []string) error {
	return inChunks(slices.Sorted(slices.Values(ids)), func(in string, args []any) error {
		rows, err := x.queryRows(strings.Replace(q, "%s", in, 1), args...)
		if err != nil {
			return err
		}
		for rows.Next() { // reading a row is what waits for its lock
		}
		return errors.Join(rows.Err(), rows.Close())
	})
}

// lockChildren locks ahead for the starts of children whose keys name runs: a
// start again, refused or not, cancels what the child's last attempt left
// below it, and every child start writes the parent. So the live subtrees come
// first, then the children, and the journal then locks the parent. Keys that
// name no run, as all of a first Spawn, cost one read.
func (x *sqlTx) lockChildren(runs []backend.NewRun) error {
	if !x.s.pg() {
		return nil
	}
	var hashes, kids []string // also one that a dead operator holds: byKey writes it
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
		ids, err := x.strings("SELECT id FROM {runs} WHERE key_hash IN ("+marks(len(part))+") AND pruned = 0", args...)
		if err != nil {
			return err
		}
		kids = append(kids, ids...)
	}
	roots := make([]journal.RunID, len(kids))
	for i, id := range kids {
		roots[i] = journal.RunID(id)
	}
	if _, err := x.lockTrees(roots...); err != nil {
		return err
	}
	return x.lockRuns(roots)
}

// lockDown locks root's subtree, then root, in the lock order, and returns
// root as it is now (nil when there is none).
func (x *sqlTx) lockDown(root journal.RunID) (*journal.RunState, error) {
	if _, err := x.lockTrees(root); err != nil {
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
	if err == nil && g.closed { // it takes no end back; and a second try, which locks no closed group ahead, holds the parent by now
		return nil
	}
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
