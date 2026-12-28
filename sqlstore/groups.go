package sqlstore

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ubgo/workflow/journal"
)

// The ends of a Spawn's group kept apart from the parent (journal.GroupTx,
// design 6.13): a child's end inserts its own row and moves the group row's
// count, and never loads or rewrites the parent. The group row's lock orders
// the ends of one group, so exactly one end finds the count full and closes
// it; only that settle loads the parent and sends Done.

var _ journal.GroupTx = (*sqlTx)(nil)

// lockGroup reads and locks a group row; ErrNotFound when the group was
// never opened.
func (x *sqlTx) lockGroup(parent journal.RunID, group string) (h string, size, ended int, closed bool, err error) {
	h = hashKey(group)
	var c int64
	q := x.s.sql("SELECT size, ended, closed FROM " + x.s.name(tblGroups) + " WHERE parent = ? AND grp_hash = ?" + x.forUpdate())
	err = x.tx.QueryRowContext(x.ctx, q, string(parent), h).Scan(&size, &ended, &c)
	if errors.Is(err, sql.ErrNoRows) {
		return h, 0, 0, false, fmt.Errorf("%w: group %s of run %s", journal.ErrNotFound, group, parent)
	}
	return h, size, ended, c == 1, err
}

// OpenGroup implements journal.GroupTx. The parent's row is locked by the
// write that opens it, so two opens of one group never race.
func (x *sqlTx) OpenGroup(parent journal.RunID, group string, size int) error {
	h := hashKey(group)
	var one int
	err := x.tx.QueryRowContext(x.ctx, x.s.sql("SELECT 1 FROM "+x.s.name(tblGroups)+" WHERE parent = ? AND grp_hash = ?"), string(parent), h).Scan(&one)
	if err == nil {
		return nil // opened already
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	_, err = x.tx.ExecContext(x.ctx, x.s.sql("INSERT INTO "+x.s.name(tblGroups)+" (parent, grp_hash, grp, size, ended, closed) VALUES (?, ?, ?, ?, 0, 0)"),
		string(parent), h, group, size)
	return err
}

// EndChild implements journal.GroupTx.
func (x *sqlTx) EndChild(parent journal.RunID, group string, e journal.GroupChildEnd) (bool, error) {
	h, size, ended, closed, err := x.lockGroup(parent, group)
	if err != nil {
		return false, err
	}
	if e.Index < 0 || e.Index >= size {
		return false, fmt.Errorf("%w: child %d of a group of %d", journal.ErrMisuse, e.Index, size)
	}
	if closed {
		return false, nil // a closed group keeps nothing
	}
	data, err := json.Marshal(e.End)
	if err != nil {
		return false, err
	}
	s := x.s
	var src string
	err = x.tx.QueryRowContext(x.ctx, s.sql("SELECT src FROM "+s.name(tblGroupEnds)+" WHERE parent = ? AND grp_hash = ? AND idx = ?"),
		string(parent), h, e.Index).Scan(&src)
	switch {
	case err == nil && src == e.From:
		return false, nil // a repeat of the end the index holds
	case err == nil: // the next attempt of a child: its end replaces the one held
		_, err = x.tx.ExecContext(x.ctx, s.sql("UPDATE "+s.name(tblGroupEnds)+" SET src = ?, data = ? WHERE parent = ? AND grp_hash = ? AND idx = ?"),
			e.From, data, string(parent), h, e.Index)
		return false, err // the index was counted, and the group is not full
	case !errors.Is(err, sql.ErrNoRows):
		return false, err
	}
	if _, err := x.tx.ExecContext(x.ctx, s.sql("INSERT INTO "+s.name(tblGroupEnds)+" (parent, grp_hash, idx, src, data) VALUES (?, ?, ?, ?, ?)"),
		string(parent), h, e.Index, e.From, data); err != nil {
		return false, err
	}
	ended++
	closed = ended == size
	_, err = x.tx.ExecContext(x.ctx, s.sql("UPDATE "+s.name(tblGroups)+" SET ended = ?, closed = ? WHERE parent = ? AND grp_hash = ?"),
		ended, boolInt(closed), string(parent), h)
	return closed, err
}

// TakeBackEnd implements journal.GroupTx.
func (x *sqlTx) TakeBackEnd(parent journal.RunID, group string, index int) error {
	h, _, ended, closed, err := x.lockGroup(parent, group)
	if err != nil || closed {
		return err
	}
	s := x.s
	res, err := x.tx.ExecContext(x.ctx, s.sql("DELETE FROM "+s.name(tblGroupEnds)+" WHERE parent = ? AND grp_hash = ? AND idx = ?"), string(parent), h, index)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return err
	}
	_, err = x.tx.ExecContext(x.ctx, s.sql("UPDATE "+s.name(tblGroups)+" SET ended = ? WHERE parent = ? AND grp_hash = ?"), ended-1, string(parent), h)
	return err
}

// GroupEnds implements journal.GroupTx.
func (x *sqlTx) GroupEnds(parent journal.RunID, group string) ([]journal.ChildEnd, error) {
	h, _, _, _, err := x.lockGroup(parent, group)
	if err != nil {
		return nil, err
	}
	rows, err := x.tx.QueryContext(x.ctx, x.s.sql("SELECT data FROM "+x.s.name(tblGroupEnds)+" WHERE parent = ? AND grp_hash = ?"), string(parent), h)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []journal.ChildEnd
	for rows.Next() {
		var data []byte
		if err := rows.Scan(&data); err != nil {
			return nil, err
		}
		var e journal.ChildEnd
		if err := json.Unmarshal(data, &e); err != nil {
			return nil, fmt.Errorf("sqlstore: a group end of run %s: %w", parent, err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// pruneGroups deletes the groups a pruned run opened.
func (x *sqlTx) pruneGroups(run string) error {
	for _, t := range []string{tblGroupEnds, tblGroups} {
		if _, err := x.tx.ExecContext(x.ctx, x.s.sql("DELETE FROM "+x.s.name(t)+" WHERE parent = ?"), run); err != nil {
			return err
		}
	}
	return nil
}
