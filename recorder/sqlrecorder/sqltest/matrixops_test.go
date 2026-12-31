package sqltest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
)

// operation is one thing the store does to the database.
type operation struct {
	name  string
	sites []string // what the store calls its parts (TestMatrixHasEveryOperation)
	setup func(t *testing.T, r rig)
	run   func(ctx context.Context, s *sqlrecorder.Store) error
	at    *regexp.Regexp    // the statement a fault comes at; nil: its first change
	rows  []string          // what holds the rows it needs, by table
	fresh bool              // there is no table yet
	ddl   bool              // it changes tables: any use of them holds it up
	reads bool              // it changes nothing
	large bool              // it reads the bodies of calls
	stays bool              // it goes on after its ctx ended, for as long as a write may take
	check func(r rig) error // its work is there, once, and nothing else changed
}

func twoCalls(at time.Time) []recorder.Call {
	return []recorder.Call{{Instance: "i", Attempt: 1, Key: "a#0", Status: journal.StatusDone, At: at},
		{Instance: "i", Attempt: 1, Key: "b#0", Status: journal.StatusDone, At: at}}
}

var labels = map[string]string{"n": "1"}

// endedRun is the run "a", ended, with two calls.
func endedRun(t *testing.T, r rig) {
	t.Helper()
	ctx := context.Background()
	if err := r.PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: "a", Flow: "f", Labels: labels, Status: workflow.StatusDone, At: at, Ended: at}}); err != nil {
		t.Fatal(err)
	}
	calls := twoCalls(at)
	calls[0].Output = r.body
	if err := r.PutCalls(ctx, "a", calls); err != nil {
		t.Fatal(err)
	}
}

func orphanCalls(id workflow.RunID) func(t *testing.T, r rig) {
	return func(t *testing.T, r rig) {
		t.Helper()
		if err := r.PutCalls(context.Background(), id, twoCalls(at)); err != nil {
			t.Fatal(err)
		}
	}
}

func archivedRun(t *testing.T, r rig) {
	t.Helper()
	endedRun(t, r)
	if _, err := r.Prune(context.Background(), pruneAt, dropAfterHour); err != nil {
		t.Fatal(err)
	}
}

// uncleared is an archived run whose prune died before it deleted the calls.
func uncleared(t *testing.T, r rig) {
	t.Helper()
	archivedRun(t, r)
	orphanCalls("a")(t, r)
	r.exec(t, "INSERT INTO "+r.prefix+"archive_left (run_id) VALUES ('a')")
}

// has checks how many rows a table holds of a run.
func (r rig) has(table, key, id string, want int) error {
	var n int
	if err := r.db.QueryRow("SELECT COUNT(*) FROM " + r.prefix + table + " WHERE " + key + " = '" + id + "'").Scan(&n); err != nil || n != want {
		return fmt.Errorf("%s of %s: %d rows, want %d (%v)", table, id, n, want, err)
	}
	return nil
}

// holds checks a run's row and the number of its calls.
func (r rig) holds(id workflow.RunID, calls int, ok func(recorder.Run) bool) error {
	got, err := r.Run(context.Background(), id)
	if err != nil || len(got.Calls) != calls || len(got.Labels) != 1 || !ok(got) {
		return fmt.Errorf("run %+v, want %d calls (%v)", got, calls, err)
	}
	return r.has("labels", "run_id", string(id), 1)
}

func firstErr(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func prune(ret recorder.Retention) func(ctx context.Context, s *sqlrecorder.Store) error {
	return func(ctx context.Context, s *sqlrecorder.Store) error {
		_, err := s.Prune(ctx, pruneAt, ret)
		return err
	}
}

var later = at.Add(time.Minute)

func migrate(ctx context.Context, s *sqlrecorder.Store) error { return s.Migrate(ctx) }

// operations are all of them; TestMatrixHasEveryOperation fails when the
// store has one more.
var operations = []operation{
	{name: "put run, first", sites: []string{"put run"}, setup: orphanCalls("a"), rows: []string{"calls"},
		run: func(ctx context.Context, s *sqlrecorder.Store) error {
			return s.PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: "a", Flow: "f", Labels: labels, Status: workflow.StatusDone, At: later, Ended: later}})
		},
		check: func(r rig) error {
			return r.holds("a", 2, func(got recorder.Run) bool { return got.At.Equal(later) })
		}},
	{name: "put run, later", sites: []string{"put run"}, setup: endedRun, rows: []string{"runs"},
		run: func(ctx context.Context, s *sqlrecorder.Store) error {
			return s.PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: "a", Status: workflow.StatusDone, At: later, Ended: later}})
		},
		check: func(r rig) error {
			return r.holds("a", 2, func(got recorder.Run) bool { return got.At.Equal(later) && got.Flow == "f" })
		}},
	{name: "put calls", sites: []string{"put calls"}, setup: endedRun, rows: []string{"runs"}, large: true,
		run: func(ctx context.Context, s *sqlrecorder.Store) error {
			return s.PutCalls(ctx, "a", append(twoCalls(later), recorder.Call{Instance: "i", Attempt: 1, Key: "c#0", Status: journal.StatusDone, At: later}))
		},
		check: func(r rig) error {
			return r.holds("a", 3, func(got recorder.Run) bool { return got.Calls[0].At.Equal(later) })
		}},
	{name: "prune orphans", sites: []string{"find orphans", "prune orphan ", "look for the database"}, setup: orphanCalls("ghost"), rows: []string{"calls"}, run: prune(dropAfterHour),
		check: func(r rig) error {
			return firstErr(r.has("calls", "run_id", "ghost", 0), r.has("archive", "id", "ghost", 0))
		}},
	{name: "prune runs", sites: []string{"find runs", "prune run "}, setup: endedRun, rows: []string{"runs"}, run: prune(dropAfterHour),
		check: func(r rig) error {
			got, err := r.Archived(context.Background(), "a")
			if err != nil || len(got.Calls) != 2 || len(got.Labels) != 1 {
				return fmt.Errorf("archived %+v (%v)", got, err)
			}
			return firstErr(r.has("archive", "id", "a", 1), r.has("runs", "id", "a", 0), r.has("calls", "run_id", "a", 0), r.has("labels", "run_id", "a", 0))
		}},
	{name: "prune runs to an archive", sites: []string{"load run ", "prune run "}, stays: true, large: true, setup: endedRun, rows: []string{"runs"},
		run: func(ctx context.Context, s *sqlrecorder.Store) error {
			ret := dropAfterHour
			ret.Archive = func(_ context.Context, runs []recorder.Run) error {
				for _, r := range runs {
					if len(r.Calls) != 2 {
						return fmt.Errorf("handed %+v", r)
					}
				}
				return nil
			}
			_, err := s.Prune(ctx, pruneAt, ret)
			return err
		},
		check: func(r rig) error {
			return firstErr(r.has("archive", "id", "a", 1), r.has("runs", "id", "a", 0), r.has("calls", "run_id", "a", 0), r.has("labels", "run_id", "a", 0))
		}},
	{name: "prune a big run", sites: []string{"prune run ", "clear run "}, setup: func(t *testing.T, r rig) { bigRun(t, r, "a") }, rows: []string{"runs"}, run: prune(dropAfterHour),
		check: func(r rig) error {
			got, err := r.Archived(context.Background(), "a")
			if err != nil || len(got.Calls) != 5 || len(got.Calls[0].Output) != 700<<10 {
				return fmt.Errorf("archived with %d calls (%v)", len(got.Calls), err)
			}
			return firstErr(r.has("archive_calls", "run_id", "a", 5), r.has("runs", "id", "a", 0), r.has("calls", "run_id", "a", 0), r.has("archive_left", "run_id", "a", 0))
		}},
	{name: "clear an archived run", sites: []string{"find archived runs", "clear run "}, setup: uncleared, rows: []string{"calls"}, run: prune(recorder.Retention{}),
		check: func(r rig) error {
			got, err := r.Archived(context.Background(), "a")
			if err != nil || len(got.Calls) != 2 {
				return fmt.Errorf("archived %+v (%v)", got, err)
			}
			return firstErr(r.has("archive_calls", "run_id", "a", 2), r.has("calls", "run_id", "a", 0), r.has("archive_left", "run_id", "a", 0))
		}},
	{name: "trim runs", sites: []string{"find runs", "trim run "}, setup: endedRun, rows: []string{"runs"}, run: prune(trimAfterHour),
		check: func(r rig) error { return r.holds("a", 0, func(got recorder.Run) bool { return got.Trimmed }) }},
	{name: "migrate, fresh", sites: []string{"migrate"}, fresh: true, run: migrate, setup: func(t *testing.T, r rig) {
		for _, tb := range []string{"runs", "calls", "labels", "archive", "archive_calls", "archive_left"} {
			r.exec(t, "DROP TABLE "+r.prefix+tb)
		}
	}, check: func(r rig) error { return r.has("runs", "id", "a", 0) }},
	{name: "migrate, upgrade", sites: []string{"migrate"}, ddl: true, run: migrate, rows: []string{"runs"}, setup: func(t *testing.T, r rig) {
		endedRun(t, r)
		r.exec(t, "ALTER TABLE "+r.prefix+"runs DROP COLUMN copied")
	}, check: func(r rig) error { return r.holds("a", 2, func(got recorder.Run) bool { return got.Copied.IsZero() }) }},
	{name: "migrate, nothing missing", sites: []string{"migrate"}, reads: true, run: migrate, setup: endedRun,
		at:    regexp.MustCompile("pg_class|information_schema|sqlite_master"),
		check: func(r rig) error { return r.holds("a", 2, func(recorder.Run) bool { return true }) }},
	{name: "heads", sites: []string{"read heads"}, reads: true, setup: endedRun, at: regexp.MustCompile("select id, "),
		run: func(ctx context.Context, s *sqlrecorder.Store) error {
			got, err := s.Heads(ctx, []workflow.RunID{"a"})
			return found(err, len(got) == 1)
		}, check: nothing},
	{name: "run", sites: []string{"read a run"}, reads: true, large: true, setup: endedRun, at: regexp.MustCompile("select id, "),
		run: func(ctx context.Context, s *sqlrecorder.Store) error {
			got, err := s.Run(ctx, "a")
			return found(err, len(got.Calls) == 2)
		}, check: nothing},
	{name: "runs", sites: []string{"read runs"}, reads: true, setup: endedRun, at: regexp.MustCompile("select id, "),
		run: func(ctx context.Context, s *sqlrecorder.Store) error {
			got, err := s.Runs(ctx, recorder.Query{Labels: labels})
			return found(err, len(got.Runs) == 1)
		}, check: nothing},
	{name: "archived", sites: []string{"read an archived run"}, reads: true, large: true, setup: archivedRun, at: regexp.MustCompile("select body, "),
		run: func(ctx context.Context, s *sqlrecorder.Store) error {
			got, err := s.Archived(ctx, "a")
			return found(err, len(got.Calls) == 2)
		}, check: nothing},
}

func nothing(rig) error { return nil }

// found is err, or that a read found something else than it should.
func found(err error, ok bool) error {
	if err == nil && !ok {
		return errors.New("it read something else")
	}
	return err
}

// breaks is where a fault comes in the operation.
func (op operation) breaks() *regexp.Regexp {
	if op.at != nil {
		return op.at
	}
	return change
}

// lockTables is what a rival holds to keep every other from a table.
func (r rig) lockTables(t *testing.T, op operation) (release func()) {
	t.Helper()
	ctx := context.Background()
	c, err := r.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	exec := func(q string, args ...any) {
		if _, err := c.ExecContext(ctx, q, args...); err != nil {
			t.Fatal(q, err)
		}
	}
	end := "ROLLBACK"
	switch {
	case r.dialect.Name() == "sqlite":
		exec("BEGIN IMMEDIATE")
	case r.dialect.Name() == "postgres" && op.fresh:
		exec("BEGIN")
		exec("SELECT pg_advisory_xact_lock($1)", advisoryKey("migrate:"+r.prefix))
	case r.dialect.Name() == "postgres":
		exec("BEGIN")
		exec("LOCK TABLE " + r.prefix + "runs, " + r.prefix + "calls, " + r.prefix + "archive IN ACCESS EXCLUSIVE MODE")
	case op.fresh:
		name := "CONCAT('sqlrecorder:', LEFT(SHA2(CONCAT(DATABASE(), '/" + r.prefix + "'), 256), 40))"
		var got int
		if err := c.QueryRowContext(ctx, "SELECT GET_LOCK("+name+", 0)").Scan(&got); err != nil || got != 1 {
			t.Fatal(got, err)
		}
		end = "DO RELEASE_LOCK(" + name + ")"
	default:
		exec("LOCK TABLES " + r.prefix + "runs WRITE, " + r.prefix + "calls WRITE, " + r.prefix + "archive WRITE")
		end = "UNLOCK TABLES"
	}
	return func() { exec(end); c.Close() }
}

// lockRows holds every row of the tables op needs.
func (r rig) lockRows(t *testing.T, op operation) (release func()) {
	t.Helper()
	tx, err := r.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for _, tb := range op.rows {
		if _, err := tx.Exec("SELECT * FROM " + r.prefix + tb + " FOR UPDATE"); err != nil {
			t.Fatal(err)
		}
	}
	return func() { _ = tx.Rollback() }
}

// read holds a snapshot of the tables open.
func (r rig) read(t *testing.T) (release func()) {
	t.Helper()
	tx, err := r.db.BeginTx(context.Background(), &sql.TxOptions{Isolation: r.snapshot(), ReadOnly: r.dialect.Name() != "sqlite"})
	if err != nil {
		t.Fatal(err)
	}
	var n int
	if err := tx.QueryRow("SELECT COUNT(*) FROM " + r.prefix + "runs, " + r.prefix + "calls").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return func() { _ = tx.Rollback() }
}

func (r rig) snapshot() sql.IsolationLevel {
	if r.dialect.Name() == "sqlite" {
		return sql.LevelDefault
	}
	return sql.LevelRepeatableRead
}
