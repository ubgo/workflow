package sqlstore

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// pruneRead is how many final runs one transaction of a Prune reads.
const pruneRead = 500

// Prune implements backend.Pruner: up to N final runs that ended before
// Before, oldest first, and never a child while its parent's run exists: a
// tree goes from its root down. A kept key keeps its row, marked pruned, with
// its final status and its start input's fingerprint, until KeysBefore; any
// other run's rows are deleted.
// Before that it takes the old generations of up to N live runs (oldgens.go),
// and after it up to N kept keys past KeysBefore are forgotten; the answer
// counts whole runs alone.
//
// It is a run of short transactions, each of which keeps what it did: a call
// that is cut off loses nothing, and no other run's row is held for long. With
// an error the answer is what was pruned before it.
func (b *Backend) Prune(ctx context.Context, req backend.PruneRequest) (int, error) {
	if err := b.pruneOld(ctx, req); err != nil {
		return 0, err
	}
	pruned := 0
	for more := true; more && pruned < req.N; {
		freed, err := b.tellAll(ctx) // the children of pruned parents are free to go
		if err != nil {
			return pruned, err
		}
		n := 0
		err = b.s.inTx(ctx, func(_ context.Context, x *sqlTx) (err error) {
			n, more, err = x.pruneStep(req.Before, min(req.N-pruned, pruneRead))
			return err
		})
		if err != nil {
			return pruned, err
		}
		pruned, more = pruned+n, more || freed
	}
	if req.KeysBefore.IsZero() {
		return pruned, nil
	}
	if _, err := b.tellAll(ctx); err != nil {
		return pruned, err
	}
	for left := req.N; left > 0; {
		n := 0
		err := b.s.inTx(ctx, func(_ context.Context, x *sqlTx) (err error) {
			n, err = x.forgetKeptKeys(req.KeysBefore, min(left, pruneRead))
			return err
		})
		if err != nil {
			return pruned, err
		}
		if left -= n; n < pruneRead {
			break
		}
	}
	return pruned, nil
}

// victim is a final run Prune may take.
type victim struct {
	id     string
	parent sql.NullString
	madeBy sql.NullString
	kept   bool // its key names it for good
	letGo  sql.NullInt64
	ref    sql.NullString
	ended  int64
}

// pruneStep reads the oldest final runs that wait for no parent, takes up to
// n of them, and marks the ones whose parent's run exists, which no later step
// or prune reads again until that run is pruned: a run is read here once, and
// once more when it may go. A run whose parent or maker another write holds is
// left as it is, for the next prune: this never waits, since two prunes hold
// runs the other asks after. progress reports whether it took or marked any,
// so whether another step may find more.
func (x *sqlTx) pruneStep(before time.Time, n int) (pruned int, progress bool, err error) {
	vs, err := x.oldestVictims(before)
	if err != nil {
		return 0, false, err
	}
	p := pruning{x: x, seen: map[string]presence{}, waitFor: map[string]bool{}, below: map[string]bool{}}
	for _, v := range vs {
		if pruned == n {
			break
		}
		took, err := p.take(v)
		if err != nil {
			return 0, false, err
		}
		if took {
			pruned++
		}
	}
	if err := p.markWaiting(); err != nil {
		return 0, false, err
	}
	return pruned, pruned > 0 || len(p.waitFor) > 0, nil
}

// oldestVictims are the final runs of a step, locked, the oldest first.
func (x *sqlTx) oldestVictims(before time.Time) ([]victim, error) {
	var vs []victim
	for _, status := range []journal.RunStatus{journal.RunDone, journal.RunCancelled} {
		got, err := x.victims(status, before)
		if err != nil {
			return nil, err
		}
		vs = append(vs, got...)
	}
	slices.SortFunc(vs, func(a, b victim) int {
		return cmp.Or(cmp.Compare(a.ended, b.ended), strings.Compare(a.id, b.id))
	})
	return vs, nil
}

// pruning is what one step knows of the runs it met.
type pruning struct {
	x       *sqlTx
	seen    map[string]presence
	wait    []string        // children to mark
	waitFor map[string]bool // their parents, the ones already marked too
	below   map[string]bool // let-go runs this step deleted: it read their children before
}

// take prunes v if it may go now. v's own row is locked (victims); the rows
// that say whether it may are locked here, each step after the one before it
// said yes: its parent's, its maker's, its groups', the ones of its key, its
// children's. None is waited for: v stays when another write holds one.
func (p *pruning) take(v victim) (took bool, err error) {
	letGo := v.letGo.Int64 == 1 || p.below[v.parent.String]
	if !letGo {
		if free, err := p.parentGone(v); err != nil || !free {
			return false, err
		}
	}
	maker, err := p.maker(v)
	if err != nil || maker == runHeld {
		return false, err
	}
	if free, err := p.x.groupsFree(v.id); err != nil || !free {
		return false, err
	}
	if !v.kept && v.ref.Valid { // the run a Get by its key finds goes with the key's side of the older ones
		if free, err := p.x.forgetKey(v.id, v.ref.String); err != nil || !free {
			return false, err
		}
	}
	if letGo {
		if free, err := p.childrenLetGo(v); err != nil || !free {
			return false, err
		}
	}
	if p.waitFor[v.id] { // its children are marked before it goes, so leaveGone finds them
		if err := p.markWaiting(); err != nil {
			return false, err
		}
	}
	if err := p.x.prune(v, maker == runThere); err != nil {
		return false, err
	}
	p.seen[v.id] = runGone
	return true, nil
}

// parentGone reports whether no parent keeps v. One that is there does, and v
// is marked to wait for it.
func (p *pruning) parentGone(v victim) (bool, error) {
	parent, err := p.x.presence(v.parent, p.seen)
	if err != nil {
		return false, err
	}
	if parent == runThere {
		p.wait, p.waitFor[v.parent.String] = append(p.wait, v.id), true
	}
	return parent == runGone, nil
}

// maker looks up the run that made v, which may ask for v's key again when it
// is a kept one.
func (p *pruning) maker(v victim) (presence, error) {
	if !v.kept {
		return runGone, nil
	}
	return p.x.presence(v.madeBy, p.seen)
}

// childrenLetGo lets the children of v, a let-go run, go before it. It reports
// false when another write holds one.
func (p *pruning) childrenLetGo(v victim) (bool, error) {
	p.below[v.id] = true
	err := p.x.letGoBelow(v.id)
	if errors.Is(err, errHeld) {
		return false, nil
	}
	return err == nil, err
}

// markWaiting marks the children met since it last did.
func (p *pruning) markWaiting() error {
	err := p.x.mark(p.wait)
	p.wait = nil
	return err
}

// letGoBelow lets the children of a let-go run go before it is deleted: with it
// goes what says that they are part of a pruned generation.
func (x *sqlTx) letGoBelow(id string) error {
	if err := x.take(tblRuns, "id", "parent = ? AND pruned = 0", id); err != nil {
		return err
	}
	_, err := x.tx.ExecContext(x.ctx, x.s.sql("UPDATE "+x.s.name(tblRuns)+" SET let_go = 1, prune_wait = NULL WHERE parent = ? AND pruned = 0"), id)
	return err
}

// mark marks final runs to wait until their parent is pruned.
func (x *sqlTx) mark(ids []string) error {
	for part := range slices.Chunk(ids, lockChunk) {
		args := make([]any, len(part))
		for i, id := range part {
			args[i] = id
		}
		if _, err := x.tx.ExecContext(x.ctx, x.s.sql("UPDATE "+x.s.name(tblRuns)+" SET prune_wait = 1 WHERE id IN ("+marks(len(part))+")"), args...); err != nil {
			return err
		}
	}
	return nil
}

// victims reads and locks the oldest final runs of a status that ended before
// the time and wait for nobody. One another prune or write holds is left to
// it, or to the next prune.
func (x *sqlTx) victims(status journal.RunStatus, before time.Time) ([]victim, error) {
	s := x.s
	rows, err := x.tx.QueryContext(x.ctx, s.sql("SELECT id, parent, made_by, keep_key, library, let_go, key_ref, ended_at FROM "+s.name(tblRuns)+
		" WHERE pruned = 0 AND status = ? AND prune_wait IS NULL AND ended_at > 0 AND ended_at < ? ORDER BY prune_wait, ended_at, id LIMIT ?"+s.skipLocked()), string(status), nanos(before), pruneRead)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []victim
	for rows.Next() {
		var (
			v         victim
			keep, lib int64
		)
		if err := rows.Scan(&v.id, &v.parent, &v.madeBy, &keep, &lib, &v.letGo, &v.ref, &v.ended); err != nil {
			return nil, err
		}
		v.kept = keep == 1 || lib == 1
		out = append(out, v)
	}
	return out, rows.Err()
}

// presence is what a prune finds of a run another one points at.
type presence int

const (
	runGone  presence = iota // pruned, or there is none
	runThere                 // there, and its row is locked, shared, until the step ends
	runHeld                  // there, in the hands of another write
)

// presence looks a run up without waiting for it. The lock on one that is
// there makes a mark that waits for it commit before the write that prunes it
// looks for marks (leaveGone). seen keeps the answers of one step.
func (x *sqlTx) presence(id sql.NullString, seen map[string]presence) (presence, error) {
	if !id.Valid {
		return runGone, nil
	}
	if p, ok := seen[id.String]; ok {
		return p, nil
	}
	look := func(lock string) (bool, error) {
		var one int
		err := x.tx.QueryRowContext(x.ctx, x.s.sql("SELECT 1 FROM "+x.s.name(tblRuns)+" WHERE id = ? AND pruned = 0"+lock), id.String).Scan(&one)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return err == nil, err
	}
	lock := ""
	if x.s.pg() {
		lock = " FOR SHARE SKIP LOCKED"
	}
	p := runThere
	there, err := look(lock)
	if err == nil && !there {
		if there, err = look(""); there {
			p = runHeld
		} else {
			p = runGone
		}
	}
	if err != nil {
		return runGone, err
	}
	seen[id.String] = p
	return p, nil
}

// waiting are the two ways a run points at a pruned one: a child marked to
// wait for its parent, and a run that does not know yet that its maker ended.
// Each is one range of an index, in the order of that index's own columns: the
// one order Postgres reads from it (ordered by id alone, "key_until IS NULL"
// walked the primary key, the whole table for a run that made nothing).
var waiting = []string{
	"parent = ? AND prune_wait = 1 ORDER BY prune_wait, id LIMIT ?",
	"made_by = ? AND key_until IS NULL ORDER BY key_until, id LIMIT ?",
}

// leaveGone leaves a goneTable row for a run about to be pruned that others
// point at.
func (x *sqlTx) leaveGone(v victim) error {
	s := x.s
	for _, cond := range waiting {
		var id string
		err := x.tx.QueryRowContext(x.ctx, s.sql("SELECT id FROM "+s.name(tblRuns)+" WHERE "+cond), v.id, 1).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return err
		}
		_, err = x.tx.ExecContext(x.ctx, s.sql("INSERT INTO "+s.name(tblGone)+" (run, ended_at) VALUES (?, ?) ON CONFLICT (run) DO NOTHING"), v.id, v.ended)
		return err
	}
	return nil
}

// tellAll tells the runs that point at pruned ones, a goneTable row at a time,
// pruneRead runs to a transaction. told reports whether it told any. A row
// whose last runs another write holds stays for the next prune.
func (b *Backend) tellAll(ctx context.Context) (told bool, err error) {
	after := ""
	for {
		var (
			gone string
			n    int
		)
		err := b.s.inTx(ctx, func(_ context.Context, x *sqlTx) (err error) {
			gone, n, err = x.tell(after)
			return err
		})
		if err != nil || gone == "" {
			return told, err
		}
		if told = told || n > 0; n == 0 {
			after = gone // told, or left: on to the next
		}
	}
}

// tell takes the first goneTable row after the id and tells up to pruneRead
// of the runs that point at it: a child may go, and a run it made keeps its
// key as long after the maker's end as after its own. With none left to tell
// the row is deleted.
func (x *sqlTx) tell(after string) (gone string, n int, err error) {
	s := x.s
	r := s.name(tblRuns)
	var ended int64
	err = x.tx.QueryRowContext(x.ctx, s.sql("SELECT run, ended_at FROM "+s.name(tblGone)+" WHERE run > ? ORDER BY run LIMIT 1"+s.skipLocked()), after).Scan(&gone, &ended)
	if errors.Is(err, sql.ErrNoRows) {
		return "", 0, nil
	}
	if err != nil {
		return "", 0, err
	}
	sets := []string{"prune_wait = NULL", ""}
	// A pruned row has no use of its own end but this: it is the key's.
	sets[1] = "key_until = ?, prune_wait = CASE WHEN pruned = 1 THEN NULL ELSE prune_wait END, ended_at = CASE WHEN pruned = 1 AND ended_at < ? THEN ? ELSE ended_at END"
	left := false
	for i, cond := range waiting {
		ids, err := x.strings("SELECT id FROM "+r+" WHERE "+cond+s.skipLocked(), gone, pruneRead)
		if err != nil {
			return "", 0, err
		}
		if len(ids) == 0 {
			var id string
			err := x.tx.QueryRowContext(x.ctx, s.sql("SELECT id FROM "+r+" WHERE "+cond), gone, 1).Scan(&id)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return "", 0, err
			}
			left = left || err == nil // held by another write
			continue
		}
		var args []any
		if i == 1 {
			args = []any{ended, ended, ended}
		}
		for _, id := range ids {
			args = append(args, id)
		}
		if _, err := x.tx.ExecContext(x.ctx, s.sql("UPDATE "+r+" SET "+sets[i]+" WHERE id IN ("+marks(len(ids))+")"), args...); err != nil {
			return "", 0, err
		}
		n += len(ids)
	}
	if n > 0 || left {
		return gone, n, nil
	}
	_, err = x.tx.ExecContext(x.ctx, s.sql("DELETE FROM "+s.name(tblGone)+" WHERE run = ?"), gone)
	return gone, 0, err
}

// prune deletes one run, or all but the row of its kept key, which waits
// marked while the run that made it is there.
func (x *sqlTx) prune(v victim, makerThere bool) error {
	s := x.s
	r := s.name(tblRuns)
	if err := x.leaveGone(v); err != nil {
		return err
	}
	for _, t := range []string{tblRecords, tblRunLimits, tblLabels} {
		if _, err := x.tx.ExecContext(x.ctx, s.sql("DELETE FROM "+s.name(t)+" WHERE run = ?"), v.id); err != nil {
			return err
		}
	}
	if err := x.pruneGroups(v.id); err != nil {
		return err
	}
	if v.kept {
		blob, err := x.keptState(v.id)
		if err != nil {
			return err
		}
		var mark any
		if makerThere { // it may ask for the key again
			mark = 1
		}
		_, err = x.tx.ExecContext(x.ctx, s.sql("UPDATE "+r+" SET pruned = 1, prune_wait = ?, ended_at = CASE WHEN key_until > ended_at THEN key_until ELSE ended_at END,"+
			" state = ?, wake_at = NULL, claim_at = NULL WHERE id = ?"), mark, blob, v.id)
		return err
	}
	_, err := x.tx.ExecContext(x.ctx, s.sql("DELETE FROM "+r+" WHERE id = ?"), v.id)
	return err
}

// keptState is the state blob a pruned run keeps beside its kept key.
func (x *sqlTx) keptState(id string) ([]byte, error) {
	var blob []byte
	if err := x.tx.QueryRowContext(x.ctx, x.s.sql("SELECT state FROM "+x.s.name(tblRuns)+" WHERE id = ?"), id).Scan(&blob); err != nil {
		return nil, err
	}
	var c core
	if err := json.Unmarshal(blob, &c); err != nil {
		// A row nobody can read never stops the prune. Its key keeps no
		// fingerprint, so a repeat of its start is refused (ErrKeyConflict),
		// never taken for a new run.
		x.s.log.LogAttrs(x.ctx, slog.LevelWarn, "sqlstore: a pruned run's start could not be read", slog.String("run", id), slog.String("error", err.Error()))
		c.State.StartFP = ""
	}
	return json.Marshal(prunedState{InputFP: c.State.StartFP})
}

// forgetKeptKeys deletes up to n rows of pruned runs that ended before the
// time, oldest first: the key is free again and nothing is left of the run,
// so the rows of kept keys do not grow for ever (4.5, D9). The row of a key
// another run made waits marked while that run exists, and then has the later
// of the two ends; while a pruned run has not told the ones it made, none is
// forgotten, which the statement that deletes reads. A row in other hands is
// left for the next prune.
func (x *sqlTx) forgetKeptKeys(before time.Time, n int) (int, error) {
	s := x.s
	r := s.name(tblRuns)
	q := "SELECT id FROM " + r + " WHERE pruned = 1 AND status = ? AND prune_wait IS NULL AND ended_at > 0 AND ended_at < ? ORDER BY prune_wait, ended_at, id LIMIT ?" + s.skipLocked()
	gone := 0
	for _, status := range []journal.RunStatus{journal.RunDone, journal.RunCancelled} {
		if gone >= n {
			break
		}
		ids, err := x.strings(q, string(status), nanos(before), n-gone)
		if err != nil {
			return gone, err
		}
		for part := range slices.Chunk(ids, lockChunk) {
			args := make([]any, len(part))
			for i, id := range part {
				args[i] = id
			}
			res, err := x.tx.ExecContext(x.ctx, s.sql("DELETE FROM "+r+" WHERE id IN ("+marks(len(part))+") AND NOT EXISTS (SELECT 1 FROM "+s.name(tblGone)+")"), args...)
			if err != nil {
				return gone, err
			}
			k, _ := res.RowsAffected()
			gone += int(k)
		}
	}
	return gone, nil
}

// forgetKey is the key index's side of pruning a run whose key it does not
// keep: when the run is the one a Get by its key finds, no run is found by
// that key any more (the memory backend's rule). It answers false, and changes
// nothing, when another write holds one of the key's older runs: the run stays,
// the latest of its key, for the next prune, since a prune never waits.
func (x *sqlTx) forgetKey(id, ref string) (free bool, err error) {
	s := x.s
	r := s.name(tblRuns)
	latest, err := x.strings("SELECT id FROM "+r+" WHERE key_hash = ?", ref)
	if err == nil && len(latest) == 0 {
		latest, err = x.strings("SELECT id FROM "+r+" WHERE key_ref = ? ORDER BY created_at DESC, id DESC LIMIT 1", ref)
	}
	if err != nil || len(latest) == 0 || latest[0] != id { // none: the latest went before, and took the key's side with it
		return err == nil, err
	}
	const olds = " WHERE key_ref = ? AND key_hash IS NULL"
	all, err := x.strings("SELECT id FROM "+r+olds, ref)
	if err != nil {
		return false, err
	}
	if s.pg() { // these alone: a later run of the key keeps its side
		mine, err := x.strings("SELECT id FROM "+r+olds+s.skipLocked(), ref)
		if err != nil {
			return false, err
		}
		slices.Sort(all)
		slices.Sort(mine)
		if !slices.Equal(all, mine) {
			return false, nil
		}
	}
	for part := range slices.Chunk(all, lockChunk) {
		args := make([]any, len(part))
		for i, id := range part {
			args[i] = id
		}
		if _, err := x.tx.ExecContext(x.ctx, s.sql("UPDATE "+r+" SET key_ref = NULL WHERE id IN ("+marks(len(part))+")"), args...); err != nil {
			return false, err
		}
	}
	return true, nil
}
