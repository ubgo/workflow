package sqltest

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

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
func TestMigrateStartsAgainAfterADeadlock(t *testing.T) {
	eachRig(t, func(t *testing.T, s rig) {
		if s.dialect.Name() != "postgres" {
			t.Skip("Postgres alone upgrades several tables in one transaction")
		}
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
	})
}

// Tables another schema of the search path holds are not this one's.
func TestMigrateIntoTheFirstSchema(t *testing.T) {
	eachRig(t, func(t *testing.T, s rig) {
		if s.dialect.Name() != "postgres" {
			t.Skip("schemas are Postgres's")
		}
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
	})
}

// A connection that goes silent when Migrate gives its lock back, or rolls
// back, does not hold it up past a short wait.
func TestMigrateEndsOnADeadConnection(t *testing.T) {
	eachRig(t, func(t *testing.T, s rig) {
		word := "release_lock"
		s.exec(t, "ALTER TABLE "+s.prefix+"runs DROP COLUMN copied")
		if s.dialect.Name() == "postgres" { // the lock goes with the transaction
			word = "rollback"
			s.exec(t, "DROP INDEX "+s.prefix+"labels_kv", "ALTER TABLE "+s.prefix+"labels DROP COLUMN vh") // it cannot be made again
		}
		p := newProxy(t, s.dialect.Name(), false)
		db, err := sql.Open(p.driver, p.dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { p.close(); db.Close() })
		far, err := sqlrecorder.New(db, s.dialect, sqlrecorder.WithPrefix(s.prefix))
		if err != nil {
			t.Fatal(err)
		}
		p.dieAt(word)
		done := make(chan error, 1)
		go func() { done <- far.Migrate(context.Background()) }()
		select {
		case err := <-done:
			if word == "rollback" && (err == nil || !strings.Contains(err.Error(), "vh")) {
				t.Fatalf("got %v, want the schema's error", err)
			}
			if word != "rollback" && err != nil {
				t.Fatal(err)
			}
			if !p.dead.Load() {
				t.Fatal("the connection never went silent")
			}
		case <-time.After(15 * time.Second):
			t.Fatal("Migrate still hangs")
		}
	})
}
