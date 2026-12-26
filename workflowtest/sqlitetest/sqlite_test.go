package sqlitetest_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/workflowtest"
	"github.com/ubgo/workflow/workflowtest/sqlitetest"
)

func sqlite() workflowtest.Harness {
	type file struct {
		path string
		db   *sql.DB
	}
	files := map[journal.InlineStore]file{}
	open := func(t *testing.T, path string) journal.InlineStore {
		s, db, err := sqlitetest.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		files[s] = file{path, db}
		return s
	}
	return workflowtest.Harness{
		New: func(t *testing.T) journal.InlineStore { return open(t, filepath.Join(t.TempDir(), "runs.db")) },
		Reopen: func(t *testing.T, s journal.InlineStore) journal.InlineStore {
			if err := files[s].db.Close(); err != nil {
				t.Fatal(err)
			}
			return open(t, files[s].path)
		},
	}
}

func TestFlowsOnSQLite(t *testing.T)   { workflowtest.FlowSuite(t, sqlite()) }
func TestJournalOnSQLite(t *testing.T) { workflowtest.JournalSuite(t, sqlite()) }

func TestKillOnSQLite(t *testing.T) {
	workflowtest.KillSuite(t, func(dir string) (journal.InlineStore, error) {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
		s, _, err := sqlitetest.Open(filepath.Join(dir, "runs.db"))
		return s, err
	})
}

func TestInteractOnSQLite(t *testing.T) { workflowtest.InteractSuite(t, sqlite()) }
