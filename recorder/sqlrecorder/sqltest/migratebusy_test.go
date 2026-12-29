package sqltest

import (
	"context"
	"database/sql"
	"errors"
	"regexp"
	"testing"
	"time"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
)

func (s rig) exec(t *testing.T, stmts ...string) {
	t.Helper()
	for _, stmt := range stmts {
		if _, err := s.db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
}

// Migrate at a normal start waits for nobody and stands in nobody's way: it
// returns while another replica's prune is held up in its transaction.
// (P8)
func TestMigrateLeavesARunningPruneAlone(t *testing.T) {
	eachRig(t, func(t *testing.T, s rig) {
		s.ended(t, "a", at)
		s.ended(t, "b", at.Add(time.Second))
		tx, err := s.db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		if _, err := tx.Exec(s.lockCalls("b")); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1) // the prune deleted a, and waits for b's call
		go func() { _, err := s.Prune(context.Background(), pruneAt, dropAfterHour); done <- err }()
		time.Sleep(400 * time.Millisecond)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.Migrate(ctx); err != nil {
			t.Errorf("Migrate beside a prune: %v", err)
		}
		_ = tx.Rollback()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

// An upgrade waits for a transaction that uses the table, and lets it end.
// (P8)
func TestMigrateUpgradesBesideAWrite(t *testing.T) {
	eachRig(t, func(t *testing.T, s rig) {
		s.ended(t, "a", at)
		s.exec(t, "ALTER TABLE "+s.prefix+"runs DROP COLUMN copied")
		s.while(t, s.lockRun("a"), func() error { return s.Migrate(context.Background()) }, "DELETE FROM "+s.prefix+"calls")
		if _, err := s.Run(context.Background(), "a"); err != nil {
			t.Fatal(err)
		}
	})
}

// An upgrade that meets a deadlock on Postgres, where it is one transaction
// over several tables, starts again. (On MySQL and SQLite each step holds
// one table, or the whole database, so none can come up.)
// (P8)
func TestMigrateStartsAgainAfterADeadlock(t *testing.T) {
	eachRig(t, func(t *testing.T, s rig) { // Postgres alone upgrades several tables in one transaction
		s.exec(t, "ALTER TABLE "+s.prefix+"runs DROP COLUMN copied", "DROP INDEX "+s.prefix+"labels_kv",
			"INSERT INTO "+s.prefix+"labels VALUES ('a', 'k', 'v', 'k', 'v')")
		// Migrate changes runs, then waits for labels; this transaction holds
		// labels and then wants runs. Its long deadlock_timeout makes Migrate
		// the one that finds the deadlock, and loses.
		s.while(t, "SET LOCAL deadlock_timeout = '60s'; DELETE FROM "+s.prefix+"labels",
			func() error { return s.Migrate(context.Background()) }, "DELETE FROM "+s.prefix+"runs")
		var n int
		if err := s.db.QueryRow("SELECT COUNT(*) FROM pg_indexes WHERE indexname = $1", s.prefix+"labels_kv").Scan(&n); err != nil || n != 1 {
			t.Fatalf("%d indexes (%v)", n, err)
		}
	}, "postgres")
}

// Tables another schema of the search path holds are not this one's.
// (P8)
func TestMigrateIntoTheFirstSchema(t *testing.T) {
	eachRig(t, func(t *testing.T, s rig) { // schemas are Postgres's
		name := s.prefix + "schema"
		s.exec(t, "CREATE SCHEMA "+name)
		t.Cleanup(func() { _, _ = s.db.Exec("DROP SCHEMA " + name + " CASCADE") })
		db, err := sql.Open("pgx", dsnOf(s.dialect.Name())+"&search_path="+name+",public")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		own, err := sqlrecorder.New(db, s.dialect, sqlrecorder.WithPrefix(s.prefix))
		if err != nil {
			t.Fatal(err)
		}
		if err := own.Migrate(context.Background()); err != nil {
			t.Fatal(err)
		}
		var n int
		if err := s.db.QueryRow("SELECT COUNT(*) FROM pg_tables WHERE schemaname = $1", name).Scan(&n); err != nil || n != 4 {
			t.Fatalf("%d tables in the first schema, want 4 (%v)", n, err)
		}
	}, "postgres")
}

// An upgrade, a call write and an orphan prune over the same run all end:
// the prune holds the calls, the write waits for them, the upgrade of runs
// waits for the write, and the prune still has to read runs. MySQL finds no
// such deadlock by itself.
// (P8)
func TestMigrateBesideAPruneAndAWrite(t *testing.T) {
	eachRig(t, func(t *testing.T, s rig) {
		ctx := context.Background()
		s.call(t, "ghost", "a#0", at)
		s.call(t, "ghost", "b#0", at)
		s.exec(t, "ALTER TABLE "+s.prefix+"runs DROP COLUMN copied")
		held, err := s.db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = held.Rollback() }()
		if _, err := held.Exec("SELECT ckey FROM " + s.prefix + "calls WHERE run_id = 'ghost' AND instance = 'i' AND attempt = 1 AND ckey = 'b#0' FOR UPDATE"); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 3)
		for _, fn := range []func() error{
			func() error { _, err := s.Prune(ctx, pruneAt, dropAfterHour); return err },
			func() error {
				return s.PutCalls(ctx, "ghost", []recorder.Call{{Instance: "i", Attempt: 1, Key: "a#0", Status: journal.StatusDone, At: at}})
			},
			func() error { return s.Migrate(ctx) },
		} {
			go func() { done <- fn() }()
			time.Sleep(300 * time.Millisecond)
		}
		start := time.Now()
		_ = held.Rollback()
		for range 3 {
			if err := <-done; err != nil {
				t.Error(err)
			}
		}
		if took := time.Since(start); took > 10*time.Second {
			t.Fatalf("they ended after %s", took)
		}
	})
}

// Every write on MySQL has the metadata lock to change every table before
// it waits for a row, so it never comes to a table behind an ALTER while it
// holds one.
// (P8)
func TestWritesOpenEveryTableFirst(t *testing.T) {
	t.Parallel()
	for _, op := range operations {
		if !aWrite(op) {
			continue
		}
		t.Run(op.name, func(t *testing.T) {
			eachRig(t, func(t *testing.T, s rig) {
				op.setup(t, s)
				release := s.lockRows(t, op)
				defer release()
				done := make(chan error, 1)
				go func() { done <- op.run(context.Background(), s.Store) }()
				// how many tables the session that waits for a row has. The
				// server reads its two lists one after the other, so the look
				// that first finds a waiter may have counted before it waited:
				// the next one tells.
				var n int
				look := func() {
					if err := s.db.QueryRow("SELECT COUNT(DISTINCT m.object_name) FROM performance_schema.metadata_locks m " +
						"WHERE m.object_type = 'TABLE' AND m.lock_status = 'GRANTED' AND m.lock_type = 'SHARED_WRITE' AND m.object_name LIKE '" + s.prefix + "%' AND m.owner_thread_id IN " +
						"(SELECT thread_id FROM performance_schema.data_locks WHERE lock_status = 'WAITING' AND object_name LIKE '" + s.prefix + "%')").Scan(&n); err != nil {
						t.Fatal(err)
					}
				}
				for end := time.Now().Add(10 * time.Second); n == 0 && time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
					look()
				}
				look()
				if n != 4 {
					t.Errorf("it had %d tables when it waited for its first row, want 4", n)
				}
				release()
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			}, "mysql")
		})
	}
}

// A replica's Migrate that fails just as it got MySQL's lock does not keep
// it in a connection of the pool.
// (P8)
func TestFailedMigrateLeavesNoLock(t *testing.T) {
	eachRig(t, func(t *testing.T, s rig) { // the lock is a transaction's elsewhere
		s.exec(t, "ALTER TABLE "+s.prefix+"runs DROP COLUMN copied")
		hook, hit := fault{word: regexp.MustCompile("get_lock"), pass: true}.hook()
		db := sql.OpenDB(&hookConnector{s.db.Driver(), s.dsn, hook})
		defer db.Close()
		far, err := sqlrecorder.New(db, s.dialect, sqlrecorder.WithPrefix(s.prefix))
		if err != nil {
			t.Fatal(err)
		}
		if err := far.Migrate(context.Background()); !errors.Is(err, context.Canceled) || !hit() {
			t.Fatalf("got %v, want the driver's error", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.Migrate(ctx); err != nil {
			t.Fatalf("the next replica: %v", err)
		}
	}, "mysql")
}
