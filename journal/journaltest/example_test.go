package journaltest_test

import (
	"testing"

	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/journal/journaltest"
)

// The test of a store: here of the one in a folder. This example only
// compiles, since a suite needs the *testing.T of a test.
func ExampleFlowSuite() {
	testStore := func(t *testing.T) { // your TestStore
		dirs := map[journal.InlineStore]string{}
		open := func(dir string) journal.InlineStore {
			s := filestore.Dir(dir)
			dirs[s] = dir
			return s
		}
		h := journaltest.Harness{
			New: func(t *testing.T) journal.InlineStore { return open(t.TempDir()) },
			Reopen: func(t *testing.T, s journal.InlineStore) journal.InlineStore {
				if err := s.(*filestore.Store).Close(); err != nil {
					t.Fatal(err)
				}
				return open(dirs[s])
			},
		}
		t.Run("journal", func(t *testing.T) { journaltest.JournalSuite(t, h) })
		t.Run("flows", func(t *testing.T) { journaltest.FlowSuite(t, h) })
	}
	_ = testStore
}
