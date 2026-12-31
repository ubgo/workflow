package filestore

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/ubgo/workflow/journal"
)

const (
	indexFile  = "run.json"
	recordsDir = "records"
	holdFile   = "held" // locked while a process runs the run
	storeLock  = ".lock"
	commitFile = ".commit" // the new indexes of a write that changes several runs
	maxName    = 200       // of a folder's name; a longer run id is hashed
)

// index is run.json: the run without its records, and which record files are
// its current ones.
type index struct {
	journal.RunState
	CallRevs   map[string]int64 `json:"callRevs,omitempty"`
	SignalRevs []int64          `json:"signalRevs,omitempty"`
	PastRevs   [][]int64        `json:"pastRevs,omitempty"`
}

// table is the journal.Table over the folder.
type table struct {
	dir string

	mu    sync.Mutex
	held  map[journal.RunID]*hold
	cache map[journal.RunID]*cached

	unsynced string // the folder of a write whose rename may not be on the disk yet

	rename func(from, to string) error // os.Rename; a test makes it fail
}

func (t *table) runDir(id journal.RunID) string {
	name := url.PathEscape(string(id))
	if len(name) > maxName {
		h := sha256.Sum256([]byte(id))
		name = name[:maxName-65] + "." + hex.EncodeToString(h[:])
	}
	if strings.HasPrefix(name, ".") {
		name = "%2E" + name[1:]
	}
	return filepath.Join(t.dir, name)
}

func (t *table) runs() ([]journal.RunID, error) {
	entries, err := os.ReadDir(t.dir)
	if err != nil {
		return nil, err
	}
	var out []journal.RunID
	var damaged []string
	var errs []error
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		var x index
		b, err := os.ReadFile(filepath.Join(t.dir, e.Name(), indexFile))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err == nil {
			err = json.Unmarshal(b, &x)
		}
		if err != nil {
			damaged = append(damaged, e.Name())
			errs = append(errs, fmt.Errorf("filestore: %s: %w", e.Name(), err))
			continue
		}
		out = append(out, x.Run)
	}
	slices.Sort(out)
	if len(damaged) > 0 {
		return out, &DamagedError{Folders: damaged, Err: errors.Join(errs...)}
	}
	return out, nil
}

// locked runs fn while nothing else reads or writes the folder, with every
// earlier write finished.
func (t *table) locked(fn func() error) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := os.MkdirAll(t.dir, 0o755); err != nil {
		return err
	}
	lock, err := os.OpenFile(filepath.Join(t.dir, storeLock), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	defer func() { _ = lock.Close() }()
	if err := waitLock(lock); err != nil {
		return err
	}
	if t.unsynced != "" {
		if err := syncDir(t.unsynced); err != nil {
			return fmt.Errorf("filestore: an earlier write is not safely on the disk: %w", err)
		}
		t.unsynced = ""
	}
	if err := t.recover(); err != nil {
		return err
	}
	return fn()
}
