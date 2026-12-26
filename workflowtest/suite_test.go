package workflowtest_test

import (
	"testing"

	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/workflowtest"
)

func memory() workflowtest.Harness {
	return workflowtest.Harness{New: func(*testing.T) journal.InlineStore { return journal.NewMemoryJournal() }}
}

// files is the file store, reopened as after the end of the process.
func files() workflowtest.Harness {
	dirs := map[journal.InlineStore]string{}
	open := func(dir string) journal.InlineStore {
		s := filestore.Dir(dir)
		dirs[s] = dir
		return s
	}
	return workflowtest.Harness{
		New: func(t *testing.T) journal.InlineStore { return open(t.TempDir()) },
		Reopen: func(t *testing.T, s journal.InlineStore) journal.InlineStore {
			if err := s.(*filestore.Store).Close(); err != nil {
				t.Fatal(err)
			}
			return open(dirs[s])
		},
	}
}

func TestFlowsOnMemory(t *testing.T) { workflowtest.FlowSuite(t, memory()) }
func TestFlowsOnFiles(t *testing.T)  { workflowtest.FlowSuite(t, files()) }

func TestJournalOnMemory(t *testing.T) { workflowtest.JournalSuite(t, memory()) }
func TestJournalOnFiles(t *testing.T)  { workflowtest.JournalSuite(t, files()) }

func TestInteractOnMemory(t *testing.T) { workflowtest.InteractSuite(t, memory()) }
func TestInteractOnFiles(t *testing.T)  { workflowtest.InteractSuite(t, files()) }
