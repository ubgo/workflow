package sqlitetest

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"modernc.org/sqlite"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
)

// A prune picks its runs before it holds the write lock; what another writer
// commits before the prune gets it is kept: a run that runs again, and the
// calls of a copy whose run row is still to come.
func TestPruneChecksAgainUnderTheLock(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	now := t0.Add(48 * time.Hour)
	again := "UPDATE recorder_runs SET status = 'running', ended = 0"
	for name, c := range map[string]struct {
		rule recorder.Rule
		run  bool
		then string
	}{
		"drop":   {recorder.Rule{Runs: time.Hour}, true, again},
		"trim":   {recorder.Rule{Calls: time.Hour}, true, again},
		"orphan": {recorder.Rule{Runs: time.Hour}, false, "UPDATE recorder_calls SET seen = " + strconv.FormatInt(now.UnixNano(), 10)},
	} {
		t.Run(name, func(t *testing.T) {
			s, db := open(t, sqlrecorder.WithArchiveTable())
			ctx := context.Background()
			if err := s.PutCalls(ctx, "a", []recorder.Call{{Instance: "i", Attempt: 1, Key: "a#0", Status: journal.StatusDone, At: t0}}); err != nil {
				t.Fatal(err)
			}
			if c.run {
				if err := s.PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: "a", Status: workflow.StatusDone, At: t0, Ended: t0}}); err != nil {
					t.Fatal(err)
				}
			}
			tx, err := db.Begin() // takes the write lock (_txlock=immediate)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback() }()
			var res recorder.PruneResult
			done := make(chan error, 1)
			go func() {
				var err error
				res, err = s.Prune(ctx, now, recorder.Retention{Rule: c.rule})
				done <- err
			}()
			select {
			case err := <-done:
				t.Fatalf("the prune did not wait: %+v %v", res, err)
			case <-time.After(300 * time.Millisecond):
			}
			if _, err := tx.Exec(c.then); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil || res != (recorder.PruneResult{}) {
				t.Fatalf("prune %+v %v", res, err)
			}
			if err := s.PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: "a", Status: workflow.StatusRunning, At: now}}); err != nil {
				t.Fatal(err)
			}
			if r, err := s.Run(ctx, "a"); err != nil || len(r.Calls) != 1 {
				t.Fatalf("run %+v %v", r, err)
			}
		})
	}
}

// Replicas that start together all migrate, on no tables and on old ones,
// also over a database opened with no busy timeout.
func TestMigrateTogether(t *testing.T) {
	for name, opts := range map[string]string{"busy timeout": "?_pragma=busy_timeout(10000)", "none": ""} {
		for _, old := range []bool{false, true} {
			t.Run(name+map[bool]string{false: ", fresh", true: ", old"}[old], func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "history.db") + opts
				ctx := context.Background()
				stores := make([]*sqlrecorder.Store, 8)
				for i := range stores {
					db, err := sql.Open("sqlite", path)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { db.Close() })
					if stores[i], err = sqlrecorder.New(db, sqlrecorder.SQLite); err != nil {
						t.Fatal(err)
					}
					if i == 0 && old {
						if err := stores[0].Migrate(ctx); err != nil {
							t.Fatal(err)
						}
						if _, err := db.Exec("ALTER TABLE recorder_runs DROP COLUMN copied"); err != nil {
							t.Fatal(err)
						}
					}
				}
				start, errs := make(chan struct{}), make(chan error, len(stores))
				var wg sync.WaitGroup
				for _, s := range stores {
					wg.Add(1)
					go func() { defer wg.Done(); <-start; errs <- s.Migrate(ctx) }()
				}
				close(start)
				wg.Wait()
				close(errs)
				for err := range errs {
					if err != nil {
						t.Fatal(err)
					}
				}
				at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
				if err := stores[0].PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: "a", Status: workflow.StatusDone, At: at, Copied: at}, Kind: recorder.FromCopy}); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

// The error of a prune whose write timeout ended names the run and the option
// that gives more time, since a run that is too big for it would stay for ever.
func TestPruneSaysHowToGiveMoreTime(t *testing.T) {
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "history.db")+"?_pragma=busy_timeout(1000)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	s, err := sqlrecorder.New(db, sqlrecorder.SQLite, sqlrecorder.WithArchiveTable(), sqlrecorder.WithWriteTimeout(300*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	done := recorder.Run{ID: "a", Flow: "f", Status: workflow.StatusDone, At: at, Ended: at, Copied: at}
	if err := s.PutRun(t.Context(), recorder.RunWrite{Run: done, Kind: recorder.FromCopy}); err != nil {
		t.Fatal(err)
	}
	other, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if _, err := other.ExecContext(t.Context(), "BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	res, err := s.Prune(t.Context(), at.Add(48*time.Hour), recorder.Retention{Rule: recorder.Rule{Runs: time.Hour}})
	if res.Deleted != 0 || !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "prune run a") || !strings.Contains(err.Error(), "WithWriteTimeout") {
		t.Fatalf("%+v, %v", res, err)
	}
	if _, err := other.ExecContext(t.Context(), "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	if res, err = s.Prune(t.Context(), at.Add(48*time.Hour), recorder.Retention{Rule: recorder.Rule{Runs: time.Hour}}); err != nil || res.Deleted != 1 {
		t.Fatalf("the next prune: %+v, %v", res, err)
	}
}

// A write waiting for another writer ends at the write timeout, whatever
// ctx it was called with and however many retries it has left. The driver
// waits out the database's busy timeout, one second here, first.
func TestWriteTimeout(t *testing.T) {
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "history.db")+"?_pragma=busy_timeout(1000)&_txlock=immediate")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	s, err := sqlrecorder.New(db, sqlrecorder.SQLite, sqlrecorder.WithRetries(100), sqlrecorder.WithWriteTimeout(300*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin() // takes the write lock (_txlock=immediate)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	start := time.Now()
	err = s.PutRun(context.Background(), recorder.RunWrite{Run: recorder.Run{ID: "a", Status: workflow.StatusRunning}})
	if took := time.Since(start); !errors.Is(err, context.DeadlineExceeded) || took > 5*time.Second {
		t.Fatalf("after %s: %v", took, err)
	}
}

// A source of any length, and names of a flow and a signal that Start refuses, do not
// keep a run out of the history: the run is written to the backend by hand here, as
// another program may.
func TestAnySourceFlowAndSignalNameIsRecorded(t *testing.T) {
	s, _ := open(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	source := strings.Repeat("s", 2*sqlrecorder.KeyLimit)
	long := source + "\x00"
	c := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	be := memory.New(memory.WithClock(c))
	eng := engine.New(be, engine.Clock(c))
	ref := workflow.RunRef{Flow: long, ID: journal.NewRunID()}
	if _, err := be.Create(ctx, backend.NewRun{ID: ref.ID, Flow: long, Instance: journal.NewInstanceID(), Version: 1, Source: source,
		Input: []byte("1"), InputFP: "sha256:1", KeyHash: "sha256", Codec: "json",
		Signal: &journal.Record{ID: long, Output: []byte("1"), Codec: "json", DeliveryID: "d1"}}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Cancel(ctx, ref); err != nil {
		t.Fatal(err)
	}
	rec, err := recorder.New(s, recorder.WithClock(c))
	if err != nil {
		t.Fatal(err)
	}
	src, err := recorder.FromEngine(eng)
	if err != nil {
		t.Fatal(err)
	}
	rc, err := rec.Reconciler(src)
	if err != nil {
		t.Fatal(err)
	}
	if rep, err := rc.Once(ctx); err != nil || rep.Copied != 1 {
		t.Fatalf("reconcile %+v %v", rep, err)
	}
	p, err := s.Runs(ctx, recorder.Query{Source: source, Flow: long})
	if err != nil || len(p.Runs) != 1 {
		t.Fatalf("found %d runs, %v", len(p.Runs), err)
	}
	if r, err := s.Run(ctx, ref.ID); err != nil || len(r.Calls) != 1 {
		t.Fatalf("run %+v %v", r, err)
	}
}

// Migrate at a normal start takes no lock: it returns while another process
// holds the write lock.
func TestMigrateLeavesAWriterAlone(t *testing.T) {
	s, db := open(t)
	tx, err := db.Begin() // takes the write lock (_txlock=immediate)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
}

// A Migrate cancelled as it takes the write lock, with it or before, does not keep it: the next
// writer has it at once. An in-memory database, which lives in its one
// connection, keeps its rows.
func TestCancelledMigrateLeavesNoLock(t *testing.T) {
	for name, c := range map[string]struct {
		dsn   string
		never bool // the transaction did not begin
	}{
		"file": {filepath.Join(t.TempDir(), "history.db"), false}, "memory": {":memory:", false}, "memory, not begun": {":memory:", true},
	} {
		dsn, never := c.dsn, c.never
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			c := &lateConnector{Drv: &sqlite.Driver{}, DSN: dsn, Word: "BEGIN IMMEDIATE", Never: never}
			db := sql.OpenDB(c)
			db.SetMaxOpenConns(1)
			t.Cleanup(func() { db.Close() })
			if _, err := db.Exec("CREATE TABLE kept (n INTEGER); INSERT INTO kept VALUES (1)"); err != nil {
				t.Fatal(err)
			}
			s, err := sqlrecorder.New(db, sqlrecorder.SQLite)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Migrate(ctx); !errors.Is(err, context.Canceled) || !c.Hit() {
				t.Fatalf("got %v, want the driver's error", err)
			}
			if name == "file" {
				other, err := sql.Open("sqlite", dsn)
				if err != nil {
					t.Fatal(err)
				}
				defer other.Close()
				if _, err := other.Exec("INSERT INTO kept VALUES (2)"); err != nil {
					t.Fatalf("another process cannot write: %v", err)
				}
			}
			var n int
			if err := db.QueryRow("SELECT COUNT(*) FROM kept").Scan(&n); err != nil || n == 0 {
				t.Fatalf("%d rows left (%v)", n, err)
			}
			if err := s.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// Whenever its ctx ends, no call of the store leaves the database locked.
func TestCancelledCallsLeaveNoLock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "history.db")
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(2000)&_txlock=immediate")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	s, err := sqlrecorder.New(db, sqlrecorder.SQLite, sqlrecorder.WithRetries(0))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	other, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(3000)") // a rollback may still be under way
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { other.Close() })
	call := []recorder.Call{{Instance: "i", Attempt: 1, Key: "a#0", Status: journal.StatusDone, At: at}}
	run := recorder.Run{ID: "a", Status: workflow.StatusRunning, At: at}
	for i := range 600 {
		if i%3 == 0 {
			var n int // the read makes it see the schema as it is now
			_ = other.QueryRow("SELECT COUNT(*) FROM sqlite_master").Scan(&n)
			if _, err := other.Exec("ALTER TABLE recorder_runs DROP COLUMN copied"); err != nil {
				t.Fatalf("round %d: the database is left locked: %v", i, err)
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Duration(i)*2*time.Microsecond)
		switch i % 3 {
		case 0:
			_ = s.Migrate(ctx)
			if err := s.Migrate(context.Background()); err != nil {
				t.Fatalf("round %d: %v", i, err)
			}
		case 1:
			_ = s.PutRun(ctx, recorder.RunWrite{Run: run})
			_ = s.PutCalls(ctx, "a", call)
		case 2:
			_, _ = s.Run(ctx, "a")
			_, _ = s.Runs(ctx, recorder.Query{})
		}
		cancel()
	}
	if _, err := other.Exec("DELETE FROM recorder_runs"); err != nil {
		t.Fatalf("the database is left locked: %v", err)
	}
}
