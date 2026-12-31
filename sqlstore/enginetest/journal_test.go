package enginetest_test

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/journal/journaltest"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// harness opens the store of one engine for the root package's suites.
func harness(e enginetest.Engine) journaltest.Harness {
	locs := map[journal.InlineStore]string{}
	return journaltest.Harness{
		New: func(t *testing.T) journal.InlineStore {
			loc := e.Loc(t)
			s := e.Open(t, loc)
			locs[s] = loc
			return s
		},
		Reopen: func(t *testing.T, s journal.InlineStore) journal.InlineStore {
			if err := s.(*sqlstore.Store).DB().Close(); err != nil {
				t.Fatal(err)
			}
			n := e.Open(t, locs[s])
			locs[n] = locs[s]
			return n
		},
	}
}

func each(t *testing.T, fn func(t *testing.T, e enginetest.Engine)) {
	for _, e := range enginetest.Engines() {
		t.Run(e.Name, func(t *testing.T) { fn(t, e) })
	}
}

func TestJournal(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) { journaltest.JournalSuite(t, harness(e)) })
}

func TestFlows(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) { journaltest.FlowSuite(t, harness(e)) })
}

func TestInteract(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) { journaltest.InteractSuite(t, harness(e)) })
}

// TestKillSQLite kills a process at every write and inside every call, on a
// SQLite file.
func TestKillSQLite(t *testing.T) {
	journaltest.KillSuite(t, func(dir string) (journal.InlineStore, error) {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
		return enginetest.OpenSQLite(filepath.Join(dir, "runs.db"))
	})
}

// killPrefix names, for the processes that TestKillPostgres starts, what the
// tables of its run start with.
const killPrefix = "WFTEST_KILL_PREFIX"

// TestKillPostgres is the same on Postgres, a table prefix per folder.
func TestKillPostgres(t *testing.T) {
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip(enginetest.EnvPostgres + " is not set")
	}
	run := os.Getenv(killPrefix)
	if run == "" { // the test itself, not a process it kills
		run = "k" + enginetest.NewPrefix()[1:7]
		if err := os.Setenv(killPrefix, run); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = os.Unsetenv(killPrefix)
			enginetest.DropPrefix(t, dsn, run)
		})
	}
	journaltest.KillSuite(t, func(dir string) (journal.InlineStore, error) {
		h := sha256.Sum256([]byte(dir))
		return enginetest.OpenPostgres(dsn, run+hex.EncodeToString(h[:3])+"_")
	})
}
