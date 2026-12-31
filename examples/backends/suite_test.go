package main

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/backendtest"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/journal/journaltest"
	"github.com/ubgo/workflow/memory"
)

// snippet:suite
func TestTimedIsABackend(t *testing.T) {
	backendtest.Suite(t, backendtest.Harness{
		New: func(t *testing.T, c clock.Clock) backend.Backend {
			return Timed{Backend: memory.New(memory.WithClock(c)), Took: func(time.Duration) {}}
		},
	})
}

// snippet:end

// snippet:journal-suite
func TestOneFileIsAStore(t *testing.T) {
	path := map[journal.InlineStore]string{}
	open := func(p string) journal.InlineStore {
		s := journal.NewStore(&oneFile{path: p}, journal.StoreOptions{})
		path[s] = p
		return s
	}
	h := journaltest.Harness{
		New:    func(t *testing.T) journal.InlineStore { return open(filepath.Join(t.TempDir(), "runs.json")) },
		Reopen: func(t *testing.T, s journal.InlineStore) journal.InlineStore { return open(path[s]) },
	}
	t.Run("journal", func(t *testing.T) { journaltest.JournalSuite(t, h) })
	t.Run("flows", func(t *testing.T) { journaltest.FlowSuite(t, h) })
}

// snippet:end
