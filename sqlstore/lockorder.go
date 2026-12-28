package sqlstore

import (
	"errors"
	"slices"
	"strings"

	"github.com/ubgo/workflow/journal"
)

// The lock order (design 6.5, "One lock order"). A write that touches
// several runs of one tree locks them bottom-up: a run's live descendants
// first, the deepest first and by id within a depth; then each run's group
// rows, after its children and before the run; then the run; then its
// parent's group row; then its parent. A child's end already goes that way
// (the child, its group row, the parent), so only the writes that go down
// the tree lock ahead: a cancel, a settle that ends the run or continues it
// as new, a reset and a resume lock the live subtree before the run, so a
// cancel of a parent and the end of its child never wait on each other in
// opposite orders. Rows outside the tree (limit rows and the waiters a
// freed slot wakes, flow and node rows) are written after the tree's rows.
// Two writes lock the run first and its subtree as the journal reaches it:
// the claim of a run a dead worker left with a cancel asked, and a child's
// start again; Postgres breaks the rare cycle and the write runs again (in
// the app's own transaction, the app runs it again). SQLite runs one writer
// at a time and locks nothing here.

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
func (x *sqlTx) lockTree(root journal.RunID) (bool, error) {
	s := x.s
	if !s.pg() || x.readOnly {
		return false, nil
	}
	r, g := s.name(tblRuns), s.name(tblGroups)
	q := "WITH RECURSIVE t(id, status, depth) AS (" +
		"SELECT id, status, 0 FROM " + r + " WHERE id = $1 AND pruned = 0" +
		" UNION ALL SELECT c.id, c.status, t.depth + 1 FROM " + r + " c JOIN t ON c.parent = t.id" +
		" WHERE (t.depth = 0 OR t.status <> 'running') AND c.status NOT IN ('done', 'cancelled') AND c.pruned = 0" +
		") SELECT id, status, depth FROM t WHERE depth > 0"
	rows, err := x.tx.QueryContext(x.ctx, q, string(root))
	if err != nil {
		return false, err
	}
	type node struct {
		id     string
		status string
		depth  int
	}
	var nodes []node
	for rows.Next() {
		var n node
		if err := rows.Scan(&n.id, &n.status, &n.depth); err != nil {
			_ = rows.Close()
			return false, err
		}
		nodes = append(nodes, n)
	}
	if err := rows.Close(); err != nil {
		return false, err
	}
	if err := rows.Err(); err != nil || len(nodes) == 0 {
		return false, err
	}
	levels := map[int][]string{0: {string(root)}}
	walked := map[int][]string{0: {string(root)}} // the runs whose children the walk read
	deepest := 0
	for _, n := range nodes {
		levels[n.depth] = append(levels[n.depth], n.id)
		if n.status != string(journal.RunRunning) {
			walked[n.depth] = append(walked[n.depth], n.id)
		}
		deepest = max(deepest, n.depth)
	}
	for d := deepest; d >= 1; d-- {
		if err := x.lockIDs("SELECT id FROM "+r+" WHERE id IN (%s) ORDER BY id"+s.forUpdate(), levels[d]); err != nil {
			return false, err
		}
		// The group rows of the runs one level up, whose children these are.
		if err := x.lockIDs("SELECT parent FROM "+g+" WHERE parent IN (%s) AND closed = 0 ORDER BY parent, grp_hash"+s.forUpdate(), walked[d-1]); err != nil {
			return false, err
		}
	}
	return true, nil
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

// lockDown locks root's subtree, then root, in the lock order, and returns
// root as it is now (nil when there is none).
func (x *sqlTx) lockDown(root journal.RunID) (*journal.RunState, error) {
	if _, err := x.lockTree(root); err != nil {
		return nil, err
	}
	return x.Run(root)
}

// lockParentGroup locks the group row a child's end goes to, after the
// child and before its parent: a reset or a resume of a child takes its
// end back from the group, and the journal reads the parent before the
// group there.
func (x *sqlTx) lockParentGroup(st *journal.RunState) error {
	if !x.s.pg() || x.readOnly || st == nil || st.Parent == nil || st.Parent.Size == 0 || st.Parent.Each {
		return nil
	}
	_, _, _, _, err := x.lockGroup(st.Parent.Run, st.Parent.Address)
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
