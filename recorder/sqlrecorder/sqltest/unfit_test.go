package sqltest

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
)

func archiveNothing(context.Context, []recorder.Run) error { return nil }

// A run that cannot be archived or deleted, for whatever reason and wherever
// it stands, is kept with its calls and named by the error of every prune;
// the others are archived and pruned, in one batch and in many.
// (P7)
func TestUnfitRunIsKept(t *testing.T) {
	t.Parallel()
	toArchive := recorder.Retention{Rule: dropAfterHour.Rule, Archive: archiveNothing}
	broken := func(t *testing.T, r rig, id string) func() { // its row cannot be read
		r.exec(t, "UPDATE "+r.prefix+"runs SET labels = '{' WHERE id = '"+id+"'")
		return func() {}
	}
	locked := func(lock func(rig, string) string) func(t *testing.T, r rig, id string) func() {
		return func(t *testing.T, r rig, id string) func() {
			tx, err := r.db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(lock(r, id)); err != nil {
				t.Fatal(err)
			}
			return func() { _ = tx.Rollback() }
		}
	}
	for name, c := range map[string]struct {
		ret     recorder.Retention
		unfit   func(t *testing.T, r rig, id string) (undo func())
		engines []string
	}{
		"dropped, broken":  {dropAfterHour, broken, everyone},
		"archived, broken": {toArchive, broken, everyone},
		"trimmed, broken":  {trimAfterHour, broken, everyone},
		"dropped, locked":  {dropAfterHour, locked(rig.lockRun), servers},
		"archived, locked": {toArchive, locked(rig.lockRun), servers},
		"trimmed, locked":  {trimAfterHour, locked(rig.lockRun), servers},
		"orphan, locked":   {dropAfterHour, locked(rig.lockCalls), servers},
		// its archive body is over the server's max_allowed_packet of 64 MiB
		"dropped, too large": {dropAfterHour, func(t *testing.T, r rig, id string) func() {
			r.exec(t, "UPDATE "+r.prefix+"calls SET output = REPEAT('x', 50000000) WHERE run_id = '"+id+"'")
			return func() {}
		}, []string{"mysql"}},
	} {
		for where, unfit := range map[string]string{"head": "r0", "middle": "r3"} {
			if name == "dropped, too large" && where == "head" {
				continue // once is enough for so much data
			}
			for _, batch := range []int{1, 2, 0} {
				if !strings.HasSuffix(name, "broken") && batch != 2 {
					continue
				}
				t.Run(fmt.Sprintf("%s, %s, batch %d", name, where, batch), func(t *testing.T) {
					t.Parallel()
					eachRig(t, func(t *testing.T, r rig) {
						orphans := strings.HasPrefix(name, "orphan")
						for i := range 7 {
							if id := workflow.RunID(fmt.Sprintf("r%d", i)); orphans {
								r.call(t, id, "a#0", at)
							} else {
								r.ended(t, id, at.Add(time.Duration(i/2))) // some end together
							}
						}
						undo := c.unfit(t, r, unfit)
						defer undo()
						db, err := sql.Open(r.engine.driver, r.dsn)
						if err != nil {
							t.Fatal(err)
						}
						defer db.Close()
						s := r.store(t, db, sqlrecorder.WithRetries(1), sqlrecorder.WithWriteTimeout(2500*time.Millisecond))
						ret := c.ret
						ret.Batch = batch
						for range 2 {
							if _, err := s.Prune(context.Background(), pruneAt, ret); err == nil || !strings.Contains(err.Error(), "run "+unfit) && !orphans ||
								strings.Contains(err.Error(), "run r5") {
								t.Fatalf("the prune's error: %v", err)
							}
						}
						for i := range 7 {
							id, left, archived := fmt.Sprintf("r%d", i), 0, 1
							if id == unfit {
								left, archived = 1, 0
							}
							if orphans || c.ret.Runs == 0 {
								archived = 0
							}
							if err := firstErr(r.has("calls", "run_id", id, left), r.has("archive", "id", id, archived)); err != nil {
								t.Error(err)
							}
						}
					}, c.engines...)
				})
			}
		}
	}
}

// The error of a prune names ten runs, and counts the others.
// (P7)
func TestPruneNamesTen(t *testing.T) {
	t.Parallel()
	eachRig(t, func(t *testing.T, r rig) {
		for i := range 13 {
			r.ended(t, workflow.RunID(fmt.Sprintf("r%02d", i)), at)
		}
		r.exec(t, "UPDATE "+r.prefix+"runs SET labels = '{' WHERE id <> 'r12'")
		res, err := r.Prune(context.Background(), pruneAt, dropAfterHour)
		if err == nil || res.Deleted != 1 {
			t.Fatalf("%+v %v", res, err)
		}
		if n := strings.Count(err.Error(), "prune run r"); n != 10 || !strings.Contains(err.Error(), "2 more runs") {
			t.Fatalf("it names %d: %v", n, err)
		}
	})
}

// A prune whose database went away ends with the run it was at, and does not
// try each of the others.
// (P2)
func TestPruneEndsWithTheDatabase(t *testing.T) {
	t.Parallel()
	atOnce(t, func(t *testing.T, r rig) {
		for i := range 10 {
			r.ended(t, workflow.RunID(fmt.Sprintf("r%d", i)), at)
		}
		s, heal := r.probe(t, way{line: func(operation) *fault { return &fault{word: change, silent: true} }}, operation{})
		start := time.Now()
		_, err := s.Prune(context.Background(), pruneAt, dropAfterHour)
		if took := time.Since(start); err == nil || took > bound+slack || !heal() {
			t.Fatalf("after %s: %v", took, err)
		}
	})
}

// Once ctx ended a prune begins no other statement but to end its
// transaction, hands nothing to the archive, and, on SQLite too, whose
// statements it does not cut, a read stops between two rows.
// (P1)
func TestNothingBeginsAfterTheEnd(t *testing.T) {
	for name, c := range map[string]struct {
		at  string // the statement during which ctx ends
		nth int    // the how manieth such
		ret recorder.Retention
	}{
		"finding":  {"order by ended", 1, dropAfterHour},
		"loading":  {"calls where run_id", 1, dropAfterHour},
		"loaded":   {"rollback", 7, dropAfterHour}, // that of the last run: before it are two finds and four runs
		"deleting": {"delete from", 1, dropAfterHour},
		"trimming": {"delete from", 1, trimAfterHour},
	} {
		t.Run(name, func(t *testing.T) {
			eachRig(t, func(t *testing.T, r rig) {
				for i := range 5 {
					r.ended(t, workflow.RunID(fmt.Sprintf("r%d", i)), at)
				}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				var after []string
				seen := 0
				db := sql.OpenDB(&hookConnector{r.db.Driver(), r.dsn, func(query string, do func() error) error {
					if ctx.Err() != nil {
						after = append(after, query)
					}
					err := do()
					if strings.Contains(query, c.at) {
						if seen++; seen == c.nth {
							cancel()
						}
					}
					return err
				}})
				defer db.Close()
				ret := c.ret
				if name == "finding" || strings.HasPrefix(name, "load") {
					ret.Archive = func(context.Context, []recorder.Run) error { t.Error("Archive was called"); return nil }
				}
				if _, err := r.store(t, db).Prune(ctx, pruneAt, ret); err == nil {
					t.Error("it returned no error")
				}
				after = slices.DeleteFunc(after, func(q string) bool { return q == "rollback" || strings.HasPrefix(q, "pragma busy_timeout") })
				if len(after) > 0 && !slices.Equal(after, []string{"row"}) { // one step tells that ctx ended
					t.Errorf("after the end it ran %q", after)
				}
			}, "sqlite", "sqlite wal")
		})
	}
}
