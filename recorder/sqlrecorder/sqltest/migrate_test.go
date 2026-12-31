package sqltest

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
)

// A runs table made before the copied column existed gets it from Migrate.
func TestMigrateUpgradesOldTables(t *testing.T) {
	eachDB(t, func(t *testing.T, e engine, db *sql.DB) {
		ctx, prefix := context.Background(), tables(t, db)
		s, err := sqlrecorder.New(db, e.dialect, sqlrecorder.WithPrefix(prefix))
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		for _, column := range []string{"runs DROP COLUMN copied", "calls DROP COLUMN unknown_outcome", "calls DROP COLUMN unsure",
			"archive DROP COLUMN output", "archive DROP COLUMN input", "archive DROP COLUMN copies"} {
			if _, err := db.Exec("ALTER TABLE " + prefix + column); err != nil {
				t.Fatal(err)
			}
		}
		w := recorder.RunWrite{Kind: recorder.FromCopy, Wrote: at, Run: recorder.Run{ID: "r1", Status: workflow.StatusDone, At: at, Copied: at}}
		if err := s.PutRun(ctx, w); err == nil {
			t.Fatal("a write to the old table did not fail")
		}
		if err := s.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		if err := s.PutRun(ctx, w); err != nil {
			t.Fatal(err)
		}
		if r, err := s.Run(ctx, "r1"); err != nil || !r.Copied.Equal(at) {
			t.Fatalf("after the upgrade %+v %v", r, err)
		}
		if _, err := s.Archived(ctx, "r1"); !errors.Is(err, workflow.ErrNotFound) {
			t.Fatalf("after the upgrade the archive answers %v", err)
		}
	})
}

// Replicas that start together all migrate, on no tables and on old ones.
func TestMigrateTogether(t *testing.T) {
	t.Parallel()
	const rounds, replicas = 5, 8
	for _, old := range []bool{false, true} {
		t.Run(map[bool]string{false: "fresh", true: "old"}[old], func(t *testing.T) {
			eachDB(t, func(t *testing.T, e engine, db *sql.DB) {
				ctx := context.Background()
				for range rounds {
					prefix := tables(t, db)
					s, err := sqlrecorder.New(db, e.dialect, sqlrecorder.WithPrefix(prefix))
					if err != nil {
						t.Fatal(err)
					}
					if old {
						if err := s.Migrate(ctx); err != nil {
							t.Fatal(err)
						}
						if _, err := db.Exec("ALTER TABLE " + prefix + "runs DROP COLUMN copied"); err != nil {
							t.Fatal(err)
						}
					}
					start, errs := make(chan struct{}), make(chan error, replicas)
					var wg sync.WaitGroup
					for range replicas {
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
					if err := s.PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: "r1", Status: workflow.StatusDone, At: at, Copied: at}, Kind: recorder.FromCopy}); err != nil {
						t.Fatal(err)
					}
				}
			})
		})
	}
}

// Migrate gives its lock back though its connection stays open in the pool:
// another process, with its own connections, goes on at once.
func TestMigrateReleasesItsLock(t *testing.T) {
	eachDB(t, func(t *testing.T, e engine, db *sql.DB) {
		other, err := sql.Open(e.driver, os.Getenv(e.env))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { other.Close() })
		prefix := tables(t, db)
		for i, on := range []*sql.DB{db, other, db} {
			s, err := sqlrecorder.New(on, e.dialect, sqlrecorder.WithPrefix(prefix))
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err = s.Migrate(ctx)
			cancel()
			if err != nil {
				t.Fatalf("migrate %d: %v", i, err)
			}
		}
	})
}
