//go:build unix

package filestore

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ubgo/workflow/journal"
)

// cutWrite makes a folder with the runs a and b in which a process died after it
// wrote the commit file of a write to both, and before it put an index in place.
// With fresh, a is a run that this write was to make.
func cutWrite(t *testing.T, fresh bool) string {
	t.Helper()
	dir := t.TempDir()
	s := Dir(dir)
	c := commit{Indexes: map[journal.RunID]json.RawMessage{}}
	for _, id := range []journal.RunID{"a", "b"} {
		must[journal.Begun](t)(s.Begin(ctx, begin(string(id))))
		c.Indexes[id] = must[[]byte](t)(os.ReadFile(filepath.Join(s.t.runDir(id), indexFile)))
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if fresh {
		if err := os.Remove(filepath.Join(s.t.runDir("a"), indexFile)); err != nil {
			t.Fatal(err)
		}
	}
	b := must[[]byte](t)(json.Marshal(c))
	if err := os.WriteFile(filepath.Join(dir, commitFile), b, 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

// A person deletes the folder of one run of a cut write. The others go on, and the
// deleted one can be made anew: its Begin makes the folder before it finishes the
// write, and the old index must not come back into it.
func TestADeletedRunStopsNoOther(t *testing.T) {
	for _, first := range []string{"b", "c", "a"} {
		t.Run("begin "+first, func(t *testing.T) {
			dir := cutWrite(t, false)
			s := Dir(dir)
			t.Cleanup(func() { _ = s.Close() })
			var old index
			if err := json.Unmarshal(must[[]byte](t)(os.ReadFile(filepath.Join(s.t.runDir("a"), indexFile))), &old); err != nil {
				t.Fatal(err)
			}
			if err := os.RemoveAll(s.t.runDir("a")); err != nil {
				t.Fatal(err)
			}
			if first == "b" {
				must[journal.View](t)(s.View(ctx, "b"))
			} else if b := must[journal.Begun](t)(s.Begin(ctx, begin(first))); b.Instance == old.Instance {
				t.Error("the deleted run came back")
			}
			if _, err := s.View(ctx, "a"); first != "a" && !errors.Is(err, journal.ErrNotFound) {
				t.Errorf("the deleted run: %v, want ErrNotFound", err)
			}
			if _, err := os.Stat(filepath.Join(dir, commitFile)); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("the commit file is still there: %v", err)
			}
		})
	}
}

// A run that the cut write was to make has its record files and no index yet. It is
// not taken for a deleted one.
func TestACutWriteMakesItsNewRun(t *testing.T) {
	s := Dir(cutWrite(t, true))
	must[journal.View](t)(s.View(ctx, "a"))
}

// An index that cannot be put in place does not keep the next one back, and the
// error names its folder and the commit file.
func TestAnUnfinishedWriteNamesItsFolder(t *testing.T) {
	dir := cutWrite(t, false)
	s := Dir(dir)
	full, put := errors.New("disk full"), map[string]bool{}
	s.t.rename = func(from, to string) error {
		put[to] = true
		if to == filepath.Join(s.t.runDir("a"), indexFile) {
			return full
		}
		return os.Rename(from, to)
	}
	_, err := s.View(ctx, "b")
	if !errors.Is(err, full) || !strings.Contains(err.Error(), s.t.runDir("a")) || !strings.Contains(err.Error(), commitFile) {
		t.Errorf("the error of an unfinished write: %v", err)
	}
	if !put[filepath.Join(s.t.runDir("b"), indexFile)] {
		t.Error("the index of the other run was not put in place")
	}
}

// The folder of a write that still has to reach the disk was deleted: there is
// nothing left to sync.
func TestADeletedRunNeedsNoSync(t *testing.T) {
	s := Dir(t.TempDir())
	t.Cleanup(func() { _ = s.Close() })
	must[journal.Begun](t)(s.Begin(ctx, begin("b")))
	s.t.unsynced = s.t.runDir("a")
	must[journal.View](t)(s.View(ctx, "b"))
}
