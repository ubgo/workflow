package sqlstore

import (
	"errors"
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
// A child start that finds the child there locks the child's old subtree and
// the child before the parent too (lockChildren). One write locks the run
// first and its subtree as the journal reaches it: the claim of a run a dead
// worker left with a cancel asked; Postgres breaks the rare cycle and the
// write runs again (in the app's own transaction, the app runs it again).
// SQLite runs one writer at a time and locks nothing here.

// errRelock says a settle found, after its run's lock, that it goes down
// the tree (a cancel was asked after it looked) without the subtree locked
// first. The transaction runs again and locks it in order this time.
var errRelock = errors.New("sqlstore: the run's subtree must be locked first")

// lockChunk bounds the ids of one locking statement.
const lockChunk = 500

// lockTree locks root's live subtree in the lock order, everything below
// root; root itself is locked next by the caller's Run. The walk goes down
// through every live run but a running one, whose cancel is only a
// request; root is walked even when it runs, since its own end cancels its
// children. It reports whether root has live children.
func (x *sqlTx) lockTree(root journal.RunID) (bool, error) { return x.lockTrees(false, root) }

// lockTrees is lockTree of several roots, level by level, so it takes one
// order with a lock of the tree they are all in. With deep it goes down
// through every run, ended or running, not only the live ones a cancel
// reaches: a refused start of a child reads all its old attempts started.
func (x *sqlTx) lockTrees(deep bool, roots ...journal.RunID) (bool, error) {
	s := x.s
	if !s.pg() || x.readOnly || len(roots) == 0 {
		return false, nil
	}
	top := make([]string, len(roots))
	seen := map[string]bool{}
	for i, id := range roots {
		top[i], seen[string(id)] = string(id), true
	}
	r, g, gp := s.name(tblRuns), s.name(tblGroups), s.name(tblGroupParts)
	levels := map[int][]string{0: top}
	walked := map[int][]string{0: top} // the runs whose children the walk read
	deepest := 0
	for len(walked[deepest]) > 0 {
		var ids, down []string
		err := x.eachChild(walked[deepest], deep, func(id, status string) {
			if seen[id] {
				return
			}
			seen[id] = true
			ids = append(ids, id)
			if deep || status != string(journal.RunRunning) {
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
	for d := deepest; d >= 1; d-- {
		if err := x.lockIDs("SELECT id FROM "+r+" WHERE id IN (%s) ORDER BY id"+s.forUpdate(), levels[d]); err != nil {
			return false, err
		}
		// The group rows of the runs one level up, whose children these are:
		// the parts, then the groups.
		if err := x.lockIDs("SELECT p.parent FROM "+gp+" p JOIN "+g+" g ON g.parent = p.parent AND g.grp_hash = p.grp_hash WHERE p.parent IN (%s) AND g.closed = 0"+
			" ORDER BY p.parent, p.grp_hash, p.part"+s.forUpdate()+" OF p", walked[d-1]); err != nil {
			return false, err
		}
		if err := x.lockIDs("SELECT parent FROM "+g+" WHERE parent IN (%s) AND closed = 0 ORDER BY parent, grp_hash"+s.forUpdate(), walked[d-1]); err != nil {
			return false, err
		}
	}
	return true, nil
}

// eachChild calls fn with every live child of parents, or every one with all. It is one statement
// per level of the tree whose parents are parameters, not one recursive
// statement: joined to the recursion, the planner guesses a run's children
// from the average over the table, and once one parent has most of the runs
// it reads the whole table for every run that ends, children or none.
func (x *sqlTx) eachChild(parents []string, all bool, fn func(id, status string)) error {
	live := " AND status NOT IN ('done', 'cancelled')"
	if all {
		live = ""
	}
	for part := range slices.Chunk(parents, lockChunk) {
		args := make([]any, len(part))
		for i, id := range part {
			args[i] = id
		}
		rows, err := x.tx.QueryContext(x.ctx, x.s.sql("SELECT id, status FROM "+x.s.name(tblRuns)+" WHERE parent IN ("+
			strings.TrimSuffix(strings.Repeat("?, ", len(part)), ", ")+")"+live+" AND pruned = 0"), args...)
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
// start again and a refused one go down the child's old subtree, and every
// child start writes the parent. So the subtrees come first, then the
// children, and the journal then locks the parent. Keys that name no run, as
// all of a first Spawn, cost one read.
func (x *sqlTx) lockChildren(runs []engine.NewRun) error {
	if !x.s.pg() {
		return nil
	}
	refused := map[string]bool{} // key hash: whether the start is refused
	var hashes []string
	for _, nr := range runs {
		if nr.Parent != nil && nr.Key != "" {
			h := hashKey(nr.Flow, nr.Key)
			hashes, refused[h] = append(hashes, h), nr.Refused != nil
		}
	}
	var again, deep []journal.RunID
	var kids []string
	for part := range slices.Chunk(hashes, lockChunk) {
		args := make([]any, len(part))
		for i, h := range part {
			args[i] = h
		}
		rows, err := x.tx.QueryContext(x.ctx, x.s.sql("SELECT id, key_hash FROM "+x.s.name(tblRuns)+" WHERE key_hash IN ("+marks(len(part))+") AND pruned = 0"), args...)
		if err != nil {
			return err
		}
		for rows.Next() {
			var id, h string
			if err := rows.Scan(&id, &h); err != nil {
				_ = rows.Close()
				return err
			}
			kids = append(kids, id)
			if refused[h] {
				deep = append(deep, journal.RunID(id))
			} else {
				again = append(again, journal.RunID(id))
			}
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
	}
	if len(deep) > 0 { // one walk for all, so there is one order
		again, deep = nil, append(deep, again...)
	}
	if _, err := x.lockTrees(len(deep) > 0, append(deep, again...)...); err != nil {
		return err
	}
	return x.lockIDs("SELECT id FROM "+x.s.name(tblRuns)+" WHERE id IN (%s) ORDER BY id"+x.s.forUpdate(), kids)
}

// lockDown locks root's subtree, then root, in the lock order, and returns
// root as it is now (nil when there is none).
func (x *sqlTx) lockDown(root journal.RunID) (*journal.RunState, error) {
	if _, err := x.lockTree(root); err != nil {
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
