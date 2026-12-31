package sqlstore

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/ubgo/workflow/journal"
)

// The ends of a Spawn's group kept apart from the parent (journal.GroupTx,
// design 6.13): a child's end inserts its own row and moves a count, and
// never loads or rewrites the parent. The count is split into parts, one row
// each, so the ends of a large fan-out do not queue on one row: an end locks
// its own part, and only the end that fills a part locks the group row and
// counts the part full there. The group row's lock orders those ends, so
// exactly one finds every part full and closes the group; only that settle
// loads the parent and sends Done. A part that is not full means the group is
// not closed.

const (
	// partChildren is how many children one part counts, until a group has
	// maxParts of them.
	partChildren = 64
	// maxParts bounds the parts of one group: a cancel of the parent locks
	// them all.
	maxParts = 64
)

// partsOf is the number of parts a group of size children is counted in.
func partsOf(size int) int { return min(max(size/partChildren, 1), maxParts) }

var _ journal.GroupTx = (*sqlTx)(nil)

// groupRow is a group's row: size and parts never change after it opened,
// and closed never goes back to false.
type groupRow struct {
	parent journal.RunID
	hash   string
	size   int
	parts  int
	filled int
	closed bool
}

// group reads a group's row without a lock; ErrNotFound when the group was
// never opened.
func (x *sqlTx) group(parent journal.RunID, group string) (groupRow, error) {
	g := groupRow{parent: parent, hash: hashKey(group)}
	return g, g.gone(x.readGroup(&g, ""))
}

// gone is the error of a statement on a group's rows: that they are not there
// is ErrNotFound. A group that was read goes when a prune takes its parent.
func (g groupRow) gone(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: a group of run %s", journal.ErrNotFound, g.parent)
	}
	return err
}

// lockGroup locks a group's row and reads it again. A caller that also locks
// a part locks the part first (the lock order, design 6.5).
func (x *sqlTx) lockGroup(g *groupRow) error { return g.gone(x.readGroup(g, x.forUpdate())) }

func (x *sqlTx) readGroup(g *groupRow, lock string) error {
	var closed int64
	q := `SELECT size, parts, filled, closed
		FROM {groups}
		WHERE parent = ? AND grp_hash = ?` + lock
	err := x.queryRow(q, string(g.parent), g.hash).Scan(&g.size, &g.parts, &g.filled, &closed)
	g.closed = closed == 1
	return err
}

// lockPart locks the part that counts index.
func (x *sqlTx) lockPart(g groupRow, index int) error {
	var part int
	q := `SELECT part
		FROM {group_parts}
		WHERE parent = ? AND grp_hash = ? AND part = ?` + x.forUpdate()
	return g.gone(x.queryRow(q, string(g.parent), g.hash, index%g.parts).Scan(&part))
}

// OpenGroup implements journal.GroupTx. The parent's row is locked by the
// write that opens it, so two opens of one group never race.
func (x *sqlTx) OpenGroup(parent journal.RunID, group string, size int) error {
	_, err := x.group(parent, group)
	if !errors.Is(err, journal.ErrNotFound) {
		return err // opened already, or a failed read
	}
	h, parts := hashKey(group), partsOf(size)
	q := `INSERT INTO {groups} (parent, grp_hash, grp, size, parts, filled, closed)
		VALUES (?, ?, ?, ?, ?, 0, 0)`
	if _, err := x.exec(q, string(parent), h, group, size, parts); err != nil {
		return err
	}
	args := make([]any, 0, 4*parts)
	for i := range parts {
		n := size / parts
		if i < size%parts {
			n++
		}
		args = append(args, string(parent), h, i, n)
	}
	q = `INSERT INTO {group_parts} (parent, grp_hash, part, size, ended)
		VALUES ` + strings.TrimSuffix(strings.Repeat("(?, ?, ?, ?, 0), ", parts), ", ")
	_, err = x.exec(q, args...)
	return err
}

// EndChild implements journal.GroupTx. The end's row is written before the
// part is locked: the child's own row is locked, so no other write has the
// same index, and the lock is held for less.
func (x *sqlTx) EndChild(parent journal.RunID, group string, e journal.GroupChildEnd) (bool, error) {
	g, err := x.group(parent, group)
	if err != nil {
		return false, err
	}
	if e.Index < 0 || e.Index >= g.size {
		return false, fmt.Errorf("%w: child %d of a group of %d", journal.ErrMisuse, e.Index, g.size)
	}
	if g.closed {
		return false, nil // a closed group keeps nothing
	}
	data, err := json.Marshal(e.End)
	if err != nil {
		return false, err
	}
	q := `INSERT INTO {group_ends} (parent, grp_hash, idx, src, data)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT (parent, grp_hash, idx) DO NOTHING`
	n, err := x.exec(q, string(parent), g.hash, e.Index, e.From, data)
	if err != nil {
		return false, err
	}
	if n == 0 {
		return false, x.replaceEnd(g, e, data) // the index was counted already
	}
	size, ended, err := x.countPart(g, e.Index, "+ 1")
	if errors.Is(err, sql.ErrNoRows) { // a prune took the parent since the read: nothing of its group stays
		if _, err := x.exec(deleteEndSQL, string(parent), g.hash, e.Index); err != nil {
			return false, err
		}
	}
	if err != nil || ended < size {
		return false, g.gone(err)
	}
	var closed int64
	q = `UPDATE {groups}
		SET filled = filled + 1, closed = CASE WHEN filled + 1 = parts THEN 1 ELSE 0 END
		WHERE parent = ? AND grp_hash = ?
		RETURNING closed`
	err = x.queryRow(q, string(parent), g.hash).Scan(&closed)
	return closed == 1, err
}

// countPart moves the count of ended children in the part of index by step, "+ 1"
// or "- 1", and answers the part's size and its new count.
func (x *sqlTx) countPart(g groupRow, index int, step string) (size, ended int, err error) {
	q := `UPDATE {group_parts}
		SET ended = ended ` + step + `
		WHERE parent = ? AND grp_hash = ? AND part = ?
		RETURNING size, ended`
	err = x.queryRow(q, string(g.parent), g.hash, index%g.parts).Scan(&size, &ended)
	return size, ended, err
}

// deleteEndSQL deletes a child's end. Its arguments are the parent, the group's
// hash and the child's index.
const deleteEndSQL = "DELETE FROM {group_ends} WHERE parent = ? AND grp_hash = ? AND idx = ?"

// replaceEnd is an end for an index that holds one: a repeat of the same end
// changes nothing, and the end of the child's next attempt replaces it unless
// the group closed. The group row is locked, so the end that closes the group
// reads either the old end or the new one, never misses the new one after it
// was kept.
func (x *sqlTx) replaceEnd(g groupRow, e journal.GroupChildEnd, data []byte) error {
	if err := x.lockGroup(&g); err != nil || g.closed {
		return err
	}
	q := `UPDATE {group_ends}
		SET src = ?, data = ?
		WHERE parent = ? AND grp_hash = ? AND idx = ? AND src <> ?`
	_, err := x.exec(q, e.From, data, string(g.parent), g.hash, e.Index, e.From)
	return err
}

// TakeBackEnd implements journal.GroupTx.
func (x *sqlTx) TakeBackEnd(parent journal.RunID, group string, index int) error {
	g, err := x.group(parent, group)
	if err != nil || g.closed {
		return err
	}
	if err := x.lockPart(g, index); err != nil {
		return err
	}
	if err := x.lockGroup(&g); err != nil || g.closed {
		return err
	}
	n, err := x.exec(deleteEndSQL, string(parent), g.hash, index)
	if err != nil || n == 0 {
		return err
	}
	size, ended, err := x.countPart(g, index, "- 1")
	if err != nil || ended < size-1 {
		return err // the part was not full
	}
	_, err = x.exec("UPDATE {groups} SET filled = filled - 1 WHERE parent = ? AND grp_hash = ?", string(parent), g.hash)
	return err
}

// GroupEnds implements journal.GroupTx.
func (x *sqlTx) GroupEnds(parent journal.RunID, group string) ([]journal.ChildEnd, error) {
	g, err := x.group(parent, group)
	if err == nil {
		err = x.lockGroup(&g)
	}
	if err != nil {
		return nil, err
	}
	scan := func(sc scanner) (e journal.ChildEnd, err error) {
		data, err := scanOne[[]byte](sc)
		if err != nil {
			return e, err
		}
		if err := json.Unmarshal(data, &e); err != nil {
			return e, &unreadableError{run: parent, err: fmt.Errorf("a group end: %w", err)}
		}
		return e, nil
	}
	return queryAll(x, scan, "SELECT data FROM {group_ends} WHERE parent = ? AND grp_hash = ?", string(parent), g.hash)
}

// groupsFree locks the groups of a run a prune may take, and reports false when
// another write holds one: a detached child of it is ending. It never waits.
func (x *sqlTx) groupsFree(run string) (bool, error) {
	if !x.s.pg() {
		return true, nil
	}
	for _, t := range []string{tblGroupParts, tblGroups} {
		if _, free, err := x.lockNoWait(t, "grp_hash", "parent = ?", run); err != nil || !free {
			return false, err
		}
	}
	return true, nil
}

// deleteGroups deletes the groups that where finds, a condition on the parent and
// the hash, which every table of a group has.
func (x *sqlTx) deleteGroups(where string, args ...any) error {
	for _, t := range []string{tblGroupEnds, tblGroupParts, tblGroups} {
		if _, err := x.exec("DELETE FROM "+x.s.name(t)+" WHERE "+where, args...); err != nil {
			return err
		}
	}
	return nil
}
