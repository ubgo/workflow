package sqlrecorder

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder/internal/dbconn"
)

// A run goes to the archive table in parts, each a transaction of its own, so
// that a run of any size gets there. Nobody sees a part: the run stays whole
// in the live tables until the last transaction writes its row in archive and
// deletes the one in runs. What a prune that dies leaves, the next goes on with.

// A part is up to partBytes of a run's calls, or partCalls of them. A call
// that is larger is a part alone. Calls are deleted up to clearBytes at a time:
// MySQL reads the whole of a row to delete it, or to lock it for an update.
const (
	partBytes  = 1 << 20
	clearBytes = 32 << 20
	partCalls  = 5000
)

// moving is a run on its way to the archive.
type moving struct {
	p      *pruning
	id     workflow.RunID
	handed *recorder.Run // the run as the retention's Archive took it; nil: there is none
	mark   int64         // the mark of the copy under way, once a part of it is there
}

// state is how a step left a run.
type state int

const (
	kept    state = iota // it is not due, or was written since: it stays
	partly               // a part of it is copied
	swept                // a part of an old copy is deleted
	moved                // it is archived, and its calls are deleted
	emptied              // it is archived, and its calls are to be deleted
)

// move archives a run still due for it, deletes it, and counts it.
func (p *pruning) move(ctx context.Context, id workflow.RunID, handed *recorder.Run) error {
	m := &moving{p: p, id: id, handed: handed}
	for {
		var now state
		var mark int64
		fresh := 2 + rand.Int64N(1<<62)&^1 // even: see marked
		if err := p.s.pool.Write(ctx, "prune run "+string(id), func(ctx context.Context, tx *dbconn.Conn) (err error) {
			now, mark, err = m.step(ctx, tx, fresh)
			return err
		}); err != nil {
			return tooSlow(ctx, err)
		}
		switch now {
		case kept:
			return nil
		case moved:
			p.res.Deleted++
			return nil
		case emptied:
			p.res.Deleted++
			return p.clear(ctx, id)
		case partly:
			m.mark = mark
		}
	}
}

// marked is what the column trimmed of a run holds: 0 or 1, or from 2 on the
// mark of a copy to the archive that is under way, whose low bit is the 0 or 1.
// Every write of the run or of its calls sets it to 0 or 1 again, under the
// lock of the row, so a mark that still stands says that nothing changed.
func (s *Store) marked(ctx context.Context, tx *dbconn.Conn, id workflow.RunID) (int64, error) {
	var mark int64
	err := tx.Row(ctx, "SELECT trimmed FROM "+s.table("runs")+" WHERE id = ?", string(id)).Scan(&mark)
	return mark, err
}

// step copies the next part of the run, and after the last one moves the run.
// It gives the mark of the copy, which is fresh for a new one.
func (m *moving) step(ctx context.Context, tx *dbconn.Conn, fresh int64) (state, int64, error) {
	s := m.p.s
	r, err := m.p.lockDue(ctx, tx, m.id)
	if err != nil || r == nil {
		return kept, 0, err
	}
	mark, err := s.marked(ctx, tx, m.id)
	if err != nil {
		return kept, 0, err
	}
	if m.mark != 0 && mark != m.mark {
		return kept, 0, nil // written since the last part
	}
	if m.mark == 0 && m.handed != nil {
		now := *r
		if now.Calls, err = s.lockedCalls(ctx, tx, m.id); err != nil || !reflect.DeepEqual(&now, m.handed) {
			return kept, 0, err // written since Archive took it: handed over again
		}
	}
	old, err := s.archivedHead(ctx, tx, m.id)
	if err != nil {
		return kept, 0, err
	}
	last, err := s.lastCopied(ctx, tx, m.id, old.copies)
	if err != nil {
		return kept, 0, err
	}
	if mark < 2 && last != nil { // the copy of a prune that died, and a write came since
		return swept, 0, s.sweep(ctx, tx, m.id, old.copies)
	}
	calls, more, err := s.nextPart(ctx, tx, m.id, last)
	if err != nil {
		return kept, 0, err
	}
	if err := s.copyCalls(ctx, tx, m.id, old.copies, calls); err != nil {
		return kept, 0, err
	}
	if !more && last != nil {
		if whole, err := s.allCopied(ctx, tx, m.id, old.copies); err != nil {
			return kept, 0, err
		} else if !whole { // the copy is of no use: the next prune makes a new one
			_, err = tx.Do(ctx, "UPDATE "+s.table("runs")+" SET trimmed = trimmed & 1 WHERE id = ?", string(m.id))
			return kept, 0, err
		}
	}
	if !more {
		how, err := m.finish(ctx, tx, *r, old, last != nil, calls)
		return how, 0, err
	}
	if mark < 2 {
		mark = fresh | mark
		_, err = tx.Do(ctx, "UPDATE "+s.table("runs")+" SET trimmed = ? WHERE id = ?", mark, string(m.id))
	}
	return partly, mark, err
}

// finish puts the run in the archive and takes it out of the history. Its
// calls go too when all of them are in calls, read by this transaction;
// before says that earlier ones copied some, and then clear deletes them.
func (m *moving) finish(ctx context.Context, tx *dbconn.Conn, r recorder.Run, old archivedHead, before bool, calls []taken) (state, error) {
	s, how := m.p.s, moved
	h := mergeHead(old, r)
	if before || len(calls) > 0 {
		h.copies++
	}
	h.Trimmed = h.copies == 0 && len(h.Calls) == 0 && (old.Trimmed || r.Trimmed)
	if err := s.putHead(ctx, tx, h); err != nil {
		return kept, err
	}
	if before {
		how = emptied
		if err := tx.Of(ctx, m.id, "DELETE FROM "+s.table("archive_left")+" WHERE run_id = ?",
			"INSERT INTO "+s.table("archive_left")+" (run_id) VALUES (?)"); err != nil {
			return kept, err
		}
	} else {
		if err := s.deleteTaken(ctx, tx, m.id, calls); err != nil {
			return kept, err
		}
		if err := s.noneLeft(ctx, tx, m.id); err != nil {
			return kept, err
		}
	}
	return how, s.deleteRun(ctx, tx, m.id)
}

// leftovers deletes the calls that a prune archived and did not come to delete.
func (p *pruning) leftovers(ctx context.Context) error {
	if !p.s.archiveTable {
		return nil
	}
	return p.pass(func(after mark) ([]mark, error) {
		return p.find(ctx, "find archived runs", "SELECT 0, run_id FROM "+p.s.table("archive_left")+" WHERE run_id > ? ORDER BY run_id", string(after.id))
	}, func(ids []workflow.RunID) error { return p.each(ctx, ids, p.clear) })
}

// clear deletes the calls of a run that the archive holds in the same state,
// some of them in each transaction. A run that has a row again keeps its
// calls: they come to the archive with it, once more.
func (p *pruning) clear(ctx context.Context, id workflow.RunID) error {
	s := p.s
	for more := true; more; {
		if err := s.pool.Write(ctx, "clear run "+string(id), func(ctx context.Context, tx *dbconn.Conn) error {
			more = false
			back, err := s.lockRunID(ctx, tx, id)
			if err != nil {
				return err
			}
			if !back {
				if more, err = s.clearSome(ctx, tx, id); err != nil || more {
					return err
				}
			}
			return tx.Of(ctx, id, "DELETE FROM "+s.table("archive_left")+" WHERE run_id = ?")
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) clearSome(ctx context.Context, tx *dbconn.Conn, id workflow.RunID) (more bool, err error) {
	if err := s.lockRunless(ctx, tx, id); err != nil {
		return false, err
	}
	h, err := s.archivedHead(ctx, tx, id)
	if err != nil {
		return false, err
	}
	// no lock: deleteTaken takes only a call that still is as it was read
	calls, more, err := s.part(ctx, tx, clearBytes, "", "SELECT c.instance, c.attempt, c.ckey, c.seen, "+s.d.callSize("c.")+" FROM "+s.table("calls")+" c"+s.d.byRun+
		" JOIN "+s.table("archive_calls")+" a ON a.run_id = c.run_id AND a.instance = c.instance AND a.attempt = c.attempt AND a.ckey = c.ckey AND a.seen = c.seen"+
		" WHERE c.run_id = ? AND a.copy = ?"+s.inOrder("c.", ""), string(id), h.copies-1)
	if err != nil {
		return false, err
	}
	return more, s.deleteTaken(ctx, tx, id, calls)
}

// inOrder sorts calls by their key's bytes, as byKey does.
func (s *Store) inOrder(of, dir string) string {
	o := s.d.collate
	return " ORDER BY " + of + "instance" + o + dir + ", " + of + "attempt" + dir + ", " + of + "ckey" + o + dir
}

// lastCopied is the last call of a copy, nil when it has none.
func (s *Store) lastCopied(ctx context.Context, tx *dbconn.Conn, id workflow.RunID, no int) (*taken, error) {
	var c taken
	err := tx.Row(ctx, "SELECT instance, attempt, ckey FROM "+s.table("archive_calls")+" WHERE run_id = ? AND copy = ?"+s.inOrder("", " DESC")+" LIMIT 1",
		string(id), no).Scan(&c.instance, &c.attempt, &c.key)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return &c, err
}

// after is the condition that a call comes after c, by its key's bytes.
func (s *Store) after(c taken) (string, []any) {
	o := s.d.collate
	return " AND (instance" + o + " > ? OR (instance = ? AND (attempt > ? OR (attempt = ? AND ckey" + o + " > ?))))",
		[]any{c.instance, c.instance, c.attempt, c.attempt, c.key}
}

// upTo is the condition that a call is c, or comes before it.
func (s *Store) upTo(c taken) (string, []any) {
	o := s.d.collate
	return " AND (instance" + o + " < ? OR (instance = ? AND (attempt < ? OR (attempt = ? AND ckey" + o + " <= ?))))",
		[]any{c.instance, c.instance, c.attempt, c.attempt, c.key}
}

// nextPart reads the calls after last that fit in a part, and reports whether
// there are more. It locks them, but not on MySQL, which would read each output,
// and lock the first call of the next run too. The lock of the run's row keeps
// its calls as they are; and a write that began when there was no row is
// waited for before the run leaves the history, by allCopied or by noneLeft.
func (s *Store) nextPart(ctx context.Context, tx *dbconn.Conn, id workflow.RunID, last *taken) (calls []taken, more bool, err error) {
	where, args, lock := "", []any{string(id)}, s.d.forUpdate
	if last != nil {
		cond, of := s.after(*last)
		where, args = cond, append(args, of...)
	}
	if s.d.name == MySQL.name {
		lock = ""
	}
	return s.part(ctx, tx, partBytes, lock, "SELECT instance, attempt, ckey, seen, "+s.d.callSize("")+" FROM "+s.table("calls")+s.d.byRun+
		" WHERE run_id = ?"+where+s.inOrder("", ""), args...)
}

// part reads the first calls a query finds, up to most bytes or partCalls of
// them and one at least, and reports whether there are more.
func (s *Store) part(ctx context.Context, tx *dbconn.Conn, most int, lock, query string, args ...any) (calls []taken, more bool, err error) {
	size := 0
	err = tx.Rows(ctx, func(r dbconn.Scanner) error {
		var c taken
		var bytes int
		if err := r.Scan(&c.instance, &c.attempt, &c.key, &c.seen, &bytes); err != nil {
			return err
		}
		size += bytes
		if more = more || len(calls) > 0 && size > most || len(calls) == partCalls; !more {
			calls = append(calls, c)
		}
		return nil
	}, query+fmt.Sprintf(" LIMIT %d", partCalls+1)+lock, args...)
	return calls, more, err
}

// allCopied reports whether a copy has every call of the run. The parts look
// only at what follows the last call copied: one that came before it, past
// the locks, is found here, as noneLeft finds it for a run of one part.
func (s *Store) allCopied(ctx context.Context, tx *dbconn.Conn, id workflow.RunID, no int) (bool, error) {
	var live, copied int
	if err := tx.Row(ctx, "SELECT COUNT(*) FROM "+s.table("calls")+s.d.byRun+" WHERE run_id = ?"+s.d.countLock, string(id)).Scan(&live); err != nil {
		return false, err
	}
	err := tx.Row(ctx, "SELECT COUNT(*) FROM "+s.table("archive_calls")+" WHERE run_id = ? AND copy = ?", string(id), no).Scan(&copied)
	return live == copied, err
}

// copyCalls copies calls to the archive, inside the database: those of one
// instance and attempt at a time, from the first key to the last.
func (s *Store) copyCalls(ctx context.Context, tx *dbconn.Conn, id workflow.RunID, no int, calls []taken) error {
	cols, o := callColumns.list(), s.d.collate
	copied := fmt.Sprintf("INSERT INTO %s (copy, %s) SELECT %d, %s FROM %s%s WHERE run_id = ? AND instance = ? AND attempt = ? AND ckey%s >= ? AND ckey%s <= ?",
		s.table("archive_calls"), cols, no, cols, s.table("calls"), s.d.byRun, o, o)
	for len(calls) > 0 {
		first, n := calls[0], 1
		for n < len(calls) && calls[n].instance == first.instance && calls[n].attempt == first.attempt {
			n++
		}
		res, err := tx.Do(ctx, copied, string(id), first.instance, first.attempt, first.key, calls[n-1].key)
		if err != nil {
			return err
		}
		if got, err := res.RowsAffected(); err != nil || got != int64(n) {
			return errors.Join(errLeft, err)
		}
		calls = calls[n:]
	}
	return nil
}

// sweep deletes some calls of a copy that never was finished.
func (s *Store) sweep(ctx context.Context, tx *dbconn.Conn, id workflow.RunID, no int) error {
	calls, _, err := s.part(ctx, tx, clearBytes, "", "SELECT instance, attempt, ckey, seen, "+s.d.callSize("")+" FROM "+s.table("archive_calls")+
		" WHERE run_id = ? AND copy = ?"+s.inOrder("", ""), string(id), no)
	if err != nil || len(calls) == 0 {
		return err
	}
	cond, of := s.upTo(calls[len(calls)-1])
	_, err = tx.Do(ctx, s.deleteOf("archive_calls")+" AND copy = ?"+cond, append([]any{string(id), no}, of...)...)
	return err
}
