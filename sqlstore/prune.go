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
// Before that it takes the old generations of up to N live runs (prune_generations.go),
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
		took, err := p.tryPrune(v)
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

// tryPrune prunes v if it may go now. v's own row is locked (victims); the rows
// that say whether it may are locked here, each step after the one before it
// said yes: its parent's, its maker's, its groups', the ones of its key, its
// children's. None is waited for: v stays when another write holds one.
func (p *pruning) tryPrune(v victim) (took bool, err error) {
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
	if err := p.x.deleteRun(v, maker); err != nil {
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
	if err := x.lockOrHeld(tblRuns, "id", "parent = ? AND pruned = 0", id); err != nil {
		return err
	}
	_, err := x.exec("UPDATE {runs} SET let_go = 1, prune_wait = NULL WHERE parent = ? AND pruned = 0", id)
	return err
}

// mark marks final runs to wait until their parent is pruned.
func (x *sqlTx) mark(ids []string) error {
	return inChunks(ids, func(in string, args []any) error {
		_, err := x.exec("UPDATE {runs} SET prune_wait = 1 WHERE id IN ("+in+")", args...)
		return err
	})
}

// victims reads and locks the oldest final runs of a status that ended before
// the time and wait for nobody. One another prune or write holds is left to
// it, or to the next prune.
func (x *sqlTx) victims(status journal.RunStatus, before time.Time) ([]victim, error) {
	s := x.s
	rows, err := x.queryRows("SELECT id, parent, made_by, keep_key, library, let_go, key_ref, ended_at FROM {runs}"+
		" WHERE pruned = 0 AND status = ? AND prune_wait IS NULL AND ended_at > 0 AND ended_at < ? ORDER BY prune_wait, ended_at, id LIMIT ?"+s.skipLocked(), string(status), nanos(before), pruneRead)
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
		err := x.queryRow("SELECT 1 FROM {runs} WHERE id = ? AND pruned = 0"+lock, id.String).Scan(&one)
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
var waiting = []pointer{
	{
		where: "parent = ? AND prune_wait = 1 ORDER BY prune_wait, id LIMIT ?",
		set:   "prune_wait = NULL",
		args:  func(int64) []any { return nil },
	},
	{
		where: "made_by = ? AND key_until IS NULL ORDER BY key_until, id LIMIT ?",
		// A pruned row has no use of its own end but this: it is the key's.
		set: `key_until = ?,
			prune_wait = CASE WHEN pruned = 1 THEN NULL ELSE prune_wait END,
			ended_at = CASE WHEN pruned = 1 AND ended_at < ? THEN ? ELSE ended_at END`,
		args: func(ended int64) []any { return []any{ended, ended, ended} },
	},
}

// pointer is one way a run points at a pruned one: the runs that do, and what is
// written of them once they know that it ended.
type pointer struct {
	where string // its arguments: the pruned run, and how many
	set   string
	args  func(ended int64) []any // the arguments of set
}

// deleteRun deletes one run, or all but the row of its kept key, which waits
// marked while the run that made it is there.
func (x *sqlTx) deleteRun(v victim, maker presence) error {
	s := x.s
	if err := x.leaveGone(v); err != nil {
		return err
	}
	for _, t := range []string{tblRecords, tblRunLimits, tblLabels} {
		if _, err := x.exec("DELETE FROM "+s.name(t)+" WHERE run = ?", v.id); err != nil {
			return err
		}
	}
	if err := x.deleteGroups("parent = ?", v.id); err != nil {
		return err
	}
	if v.kept {
		blob, err := x.keptState(v.id)
		if err != nil {
			return err
		}
		var mark any
		if maker == runThere { // it may ask for the key again
			mark = 1
		}
		_, err = x.exec("UPDATE {runs} SET pruned = 1, prune_wait = ?, ended_at = CASE WHEN key_until > ended_at THEN key_until ELSE ended_at END,"+
			" state = ?, wake_at = NULL, claim_at = NULL WHERE id = ?", mark, blob, v.id)
		return err
	}
	_, err := x.exec("DELETE FROM {runs} WHERE id = ?", v.id)
	return err
}

// keptState is the state blob a pruned run keeps beside its kept key.
func (x *sqlTx) keptState(id string) ([]byte, error) {
	var blob []byte
	if err := x.queryRow("SELECT state FROM {runs} WHERE id = ?", id).Scan(&blob); err != nil {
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
