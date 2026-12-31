package workflowtest_test

import (
	"bytes"
	"testing"

	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/workflowtest"
)

func memory() workflowtest.Harness {
	return workflowtest.Harness{New: func(*testing.T) journal.InlineStore { return journal.NewMemoryJournal() }}
}

// fileStore is the file store with a way to forget what its process runs: a
// suite has a second worker take a run over while the first still stands in it.
type fileStore struct{ *filestore.Store }

func (s fileStore) Forget() { _ = s.Close() }

// files is the file store, reopened as after the end of the process.
func files() workflowtest.Harness {
	dirs := map[journal.InlineStore]string{}
	open := func(dir string) journal.InlineStore {
		s := fileStore{filestore.Dir(dir)}
		dirs[s] = dir
		return s
	}
	return workflowtest.Harness{
		New: func(t *testing.T) journal.InlineStore { return open(t.TempDir()) },
		Reopen: func(t *testing.T, s journal.InlineStore) journal.InlineStore {
			if err := s.(fileStore).Close(); err != nil {
				t.Fatal(err)
			}
			return open(dirs[s])
		},
	}
}

func TestFlowsOnMemory(t *testing.T) { workflowtest.FlowSuite(t, memory()) }

// Every flow behaves the same when what it saves is encrypted.
func TestFlowsEncrypted(t *testing.T) {
	key := func(id string, b byte) codec.Key { return codec.Key{ID: id, Secret: bytes.Repeat([]byte{b}, 32)} }
	c, err := codec.Encrypted(codec.JSON(), codec.Keys{Seal: []codec.Key{key("s", 1)}, Hash: []codec.Key{key("h", 2)}})
	if err != nil {
		t.Fatal(err)
	}
	workflowtest.FlowSuite(t, workflowtest.Harness{New: func(*testing.T) journal.InlineStore { return journal.WithCodec(journal.NewMemoryJournal(), c) }})
}

func TestFlowsOnFiles(t *testing.T) { workflowtest.FlowSuite(t, files()) }

func TestJournalOnMemory(t *testing.T) { workflowtest.JournalSuite(t, memory()) }
func TestJournalOnFiles(t *testing.T)  { workflowtest.JournalSuite(t, files()) }

func TestInteractOnMemory(t *testing.T) { workflowtest.InteractSuite(t, memory()) }
func TestInteractOnFiles(t *testing.T)  { workflowtest.InteractSuite(t, files()) }
