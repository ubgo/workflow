package sqlstore

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// How a prune goes:
//
//  1. pruneOld takes the old generations of runs that are still live
//     (prune_generations.go).
//  2. pruneWhole takes final runs, the oldest first, from the root of a tree down, in steps
//     that are bounded by their time (prune_steps.go).
//     A child whose parent is still there is marked to wait for it (prune_wait),
//     and no step reads it again until then. So is the undo of a run that is there.
//  3. A run that others point at leaves a row in the gone table. tell clears the
//     marks of those runs, and deletes the row last (prune_keys.go).
//  4. A run whose key is kept leaves its row behind, marked pruned, until
//     forgetKeptKeys takes it.
//
// Beside the runs, pruneBuckets deletes the rows of rate limit buckets that have drained.
//
// Every step is a transaction of its own, bounded by its time or by a number of rows, so a
// prune that is cut off keeps all but its last step. None waits for a row that another
// write holds: two prunes hold runs the other asks after. What is held stays for the next
// prune.

// pruneRead is how many rows one transaction reads that tells runs of a pruned one, or
// forgets kept keys: a few statements by id, whatever their number.
const pruneRead = 500

// Prune implements backend.Pruner: it deletes up to N final runs that ended before
// Before, the old generations of up to N live runs, the rate limit buckets that have
// drained, for a quarter of its time, and up to N kept keys that ended before KeysBefore. A child stays while its
// parent is there, and the undo of a run while that run is there. The answer counts whole
// runs alone; with an error it is what was pruned until then. With an N of 0 or below it
// deletes nothing.
func (b *Backend) Prune(ctx context.Context, req backend.PruneRequest) (int, error) {
	if req.N = backend.UpTo(req.N); req.N == 0 {
		return 0, nil
	}
	if err := b.pruneOld(ctx, req); err != nil {
		return 0, err
	}
	if err := b.pruneBuckets(ctx); err != nil {
		return 0, err
	}
	pruned, err := b.pruneWhole(ctx, req)
	if err != nil || req.KeysBefore.IsZero() {
		return pruned, err
	}
	if _, err := b.tellAll(ctx); err != nil {
		return pruned, err
	}
	for left := req.N; left > 0; {
		n := 0
		err := b.s.inTx(ctx, func(x *sqlTx) (err error) {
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
	parent sql.NullString // the run it stays with: its parent, or the one it undid an effect of
	madeBy sql.NullString
	kept   bool           // its key names it for good
	letGo  int64          // 1: its parent has forgotten it, so it need not wait for it
	ref    sql.NullString // the hash of a key it is found by, held or not
	ended  int64
	bad    error // a number column holds none, which SQLite allows
}

// pruneRuns reads the oldest final runs that wait for no parent, prunes as many of them as
// step s has room and time for, one at least, and marks the ones whose parent is there.
func (x *sqlTx) pruneRuns(s *pruneStep) error {
	s.first, s.at, s.pruned, s.marked = "", "", 0, false // the transaction may run again
	began := time.Now()
	vs, err := x.oldestVictims(s.before, s.alone)
	if err != nil {
		return err
	}
	p := pruning{x: x, seen: map[string]presence{}, waitFor: map[string]bool{}, below: map[string]bool{}, forgot: map[string]bool{}, limits: map[string]bool{}}
	for _, v := range vs {
		did := s.pruned > 0 || len(p.waitFor) > 0
		if s.pruned == s.n || did && time.Since(began) > s.within.step {
			break
		}
		if s.at = v.id; s.first == "" {
			s.first = v.id
		}
		if v.bad != nil {
			if err := x.putOffUnread(v, s.before); err != nil {
				return err
			}
			s.marked = true // the next step reads on behind it
			continue
		}
		took, err := p.tryPrune(v)
		if err != nil {
			return err
		}
		if took {
			s.pruned++
		}
	}
	if err := p.markWaiting(); err != nil {
		return err
	}
	s.marked = s.marked || len(p.waitFor) > 0
	return x.forgetLimits(slices.Sorted(maps.Keys(p.limits)))
}

// oldestVictims are the runs of a step, done and cancelled, the oldest first, or the one
// run alone, unless it is "".
func (x *sqlTx) oldestVictims(before time.Time, alone string) ([]victim, error) {
	var vs []victim
	for _, status := range []journal.RunStatus{journal.RunDone, journal.RunCancelled} {
		got, err := x.victims(status, before, alone)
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
	waitFor map[string]bool // the parents of all children noted so far
	below   map[string]bool // forgotten runs this step pruned: it read their children before
	forgot  map[string]bool // keys whose older runs lost them in this step
	limits  map[string]bool // limit keys the pruned runs named, by their hashes
}

// tryPrune prunes v if it may go now; the caller holds its row. It locks the rows
// that say whether it may, one kind after the other: its parent, its maker, its
// groups, the runs of its key, its children. took is false when a parent keeps v
// or another write holds one of them.
func (p *pruning) tryPrune(v victim) (took bool, err error) {
	letGo := v.letGo == 1 || p.below[v.parent.String]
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
	if free, err := p.forgetKey(v); err != nil || !free {
		return false, err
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
	named, err := p.x.strings("DELETE FROM {run_limits} WHERE run = ? RETURNING key_hash", v.id)
	if err != nil {
		return false, err
	}
	for _, k := range named {
		p.limits[k] = true
	}
	if err := p.x.deleteRun(v, maker); err != nil {
		return false, err
	}
	p.seen[v.id] = runGone
	return true, nil
}

// parentGone reports whether no parent keeps v, nor the run it undid an effect of. When one
// is there, v is noted to be marked.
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

// maker looks up the run that made v. It matters for a kept key alone, which that
// run may ask for again.
func (p *pruning) maker(v victim) (presence, error) {
	if !v.kept {
		return runGone, nil
	}
	return p.x.presence(v.madeBy, p.seen)
}

// forgetKey makes sure that the key of v finds no older run once v is gone; false
// when another write holds one of them. Once in a step for a key: v has lost it too
// then, and to look again would walk what the first time left in the index.
func (p *pruning) forgetKey(v victim) (bool, error) {
	if v.kept || !v.ref.Valid || p.forgot[v.ref.String] {
		return true, nil
	}
	free, forgot, err := p.x.forgetKey(v.id, v.ref.String)
	if forgot {
		p.forgot[v.ref.String] = true
	}
	return free, err
}

// childrenLetGo is letGoBelow for v: false when another write holds a child.
func (p *pruning) childrenLetGo(v victim) (bool, error) {
	err := p.x.letGoBelow(v.id)
	if errors.Is(err, errHeld) {
		return false, nil // v stays, so its other children wait for it as before
	}
	p.below[v.id] = err == nil
	return err == nil, err
}

// markWaiting marks the children noted since the last call.
func (p *pruning) markWaiting() error {
	err := p.x.mark(p.wait)
	p.wait = nil
	return err
}

// letGoBelow marks the children of a run its parent has forgotten as forgotten
// too, before the run is deleted: nothing else says it of them. errHeld when
// another write holds one. However many they are, they go with their run (stepRuns).
func (x *sqlTx) letGoBelow(id string) error {
	if err := x.lockOrHeld(tblRuns, "id", "parent = ? AND pruned = 0", id); err != nil {
		return err
	}
	_, err := x.exec("UPDATE {runs} SET let_go = 1, prune_wait = "+noParent+" WHERE parent = ? AND pruned = 0", id)
	return err
}

// mark marks final runs to wait until their parent is pruned.
func (x *sqlTx) mark(ids []string) error {
	return inChunks(ids, func(in string, args []any) error {
		_, err := x.exec("UPDATE {runs} SET prune_wait = 1 WHERE id IN ("+in+")", args...)
		return err
	})
}

// victims reads and locks the oldest runs of a final status that ended before the
// time and wait for no parent. One that another write holds is passed over.
func (x *sqlTx) victims(status journal.RunStatus, before time.Time, alone string) ([]victim, error) {
	now, err := x.now()
	if err != nil {
		return nil, err
	}
	// Only an operator has a lease on a final run: the reset that follows must find it.
	only, args := "", []any{string(status), nanos(before), nanos(now)}
	if alone != "" {
		only, args = " AND id = ?", append(args, alone)
	}
	q := `SELECT id, COALESCE(parent, undo_of), made_by, keep_key, library, let_go, key_ref, ended_at
		FROM {runs}
		WHERE pruned = 0 AND status = ? AND prune_wait IS NULL AND ended_at > 0 AND ended_at < ? AND lease_until <= ?` + only + `
		ORDER BY prune_wait, ended_at, id
		LIMIT ?` + x.s.skipLocked()
	return queryAll(x, scanVictim, q, append(args, stepRead)...)
}

// scanVictim reads a row of victims.
func scanVictim(sc scanner) (v victim, err error) {
	var (
		keep, lib int64
		nums      dbx.Numbers
	)
	err = sc.Scan(&v.id, &v.parent, &v.madeBy, nums.Into("keep_key", &keep), nums.Into("library", &lib),
		nums.IntoOrNull("let_go", &v.letGo), &v.ref, nums.Into("ended_at", &v.ended))
	v.kept, v.bad = keep == 1 || lib == 1, nums.Take()
	return v, err
}

// presence is what a prune finds of a run another one points at.
type presence int

const (
	runGone  presence = iota // pruned, or there is none
	runThere                 // there, and its row is locked, shared, until the step ends
	runHeld                  // there, in the hands of another write
)

// presence looks a run up without waiting for it, and locks one that is there,
// shared: whoever prunes that one then finds the marks this step leaves for it.
// seen keeps the answers of one step.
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

// waiting are the ways a run points at a pruned one: a child that waits for its parent, an
// undo that waits for the run it undid an effect of, and a run that does not know yet that
// its maker ended. Each is one range of an index, ordered by that index's own columns: by
// id alone, Postgres walks the whole table for a run that made nothing.
var waiting = []pointer{
	{
		where: "parent = ? AND prune_wait = 1 ORDER BY prune_wait, id LIMIT ?",
		set:   "prune_wait = NULL",
		args:  func(int64) []any { return nil },
	},
	{
		where: "undo_of = ? AND prune_wait = 1 ORDER BY prune_wait, id LIMIT ?",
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

// forgetLimits deletes the rows of the limit keys that no run names any more, or an app
// with a key for each customer keeps one for ever. A cap that a person set stays, and so
// does a key with a slot in use. One whose row another write holds stays too: that is a
// run that names it, and goes with that run. A run that comes to name the key meanwhile
// makes the row again at its admission.
func (x *sqlTx) forgetLimits(keys []string) error {
	return inChunks(keys, func(in string, args []any) error {
		idle, err := x.strings(`SELECT l.key_hash
			FROM {limits} l
			WHERE l.key_hash IN (`+in+`) AND l.by_code = 1 AND l.held = 0
				AND NOT EXISTS (SELECT 1 FROM {run_limits} r WHERE r.key_hash = l.key_hash)
			ORDER BY l.key_hash`+x.s.skipLocked(), args...)
		if err != nil || len(idle) == 0 {
			return err
		}
		_, err = x.exec("DELETE FROM {limits} WHERE key_hash IN ("+marks(len(idle))+")", stringArgs(idle)...)
		return err
	})
}

// deleteRun deletes a run and all rows of it but its limit keys, which tryPrune deletes. The
// row of a kept key stays, marked pruned, and marked to wait too while the run that made it
// is there.
func (x *sqlTx) deleteRun(v victim, maker presence) error {
	if err := x.leaveGone(v); err != nil {
		return err
	}
	for _, t := range []string{tblRecords, tblLabels} {
		if _, err := x.exec("DELETE FROM "+x.s.name(t)+" WHERE run = ?", v.id); err != nil {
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
		q := `UPDATE {runs}
			SET pruned = 1, prune_wait = ?,
				ended_at = CASE WHEN key_until > ended_at THEN key_until ELSE ended_at END,
				state = ?, wake_at = NULL, claim_at = NULL
			WHERE id = ?`
		_, err = x.exec(q, mark, blob, v.id)
		return err
	}
	_, err := x.exec("DELETE FROM {runs} WHERE id = ?", v.id)
	return err
}

// keptState is what a pruned run with a kept key keeps of its state.
func (x *sqlTx) keptState(id string) ([]byte, error) {
	var blob []byte
	if err := x.queryRow("SELECT state FROM {runs} WHERE id = ?", id).Scan(&blob); err != nil {
		return nil, err
	}
	var c struct { // no more of it, so the row of a newer release gives it too
		State struct {
			StartFP string `json:"startFP"`
		} `json:"state"`
	}
	if err := json.Unmarshal(blob, &c); err != nil {
		// A row nobody can read does not stop the prune. Its key keeps no
		// fingerprint: a repeat of its start is ErrKeyConflict, not a new run.
		x.s.log.LogAttrs(x.ctx, slog.LevelWarn, "sqlstore: a pruned run's start could not be read",
			slog.String("run", id), slog.String("error", err.Error()))
		c.State.StartFP = ""
	}
	return json.Marshal(prunedState{InputFP: c.State.StartFP})
}
