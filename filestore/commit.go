package filestore

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"github.com/ubgo/workflow/journal"
)

// commit is the new indexes of one write.
type commit struct {
	Indexes map[journal.RunID]json.RawMessage `json:"indexes"`
}

// recover finishes a write whose process died, or whose disk failed, between
// two indexes.
func (t *table) recover() error {
	b, err := os.ReadFile(filepath.Join(t.dir, commitFile))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	var c commit
	if err == nil {
		err = json.Unmarshal(b, &c)
	}
	if err == nil {
		err = t.finish(c)
	}
	if err != nil {
		return fmt.Errorf("filestore: finishing an earlier write, which is in %s: %w", filepath.Join(t.dir, commitFile), err)
	}
	return nil
}

// finish puts a commit file's indexes in place and removes it. Until it is
// gone no Update goes on, so it never writes over a newer index.
func (t *table) finish(c commit) error {
	if err := syncDir(t.dir); err != nil { // no index before the commit file is sure to last
		return err
	}
	if err := t.replace(c); err != nil {
		return err
	}
	if err := os.Remove(filepath.Join(t.dir, commitFile)); err != nil {
		return err
	}
	return syncDir(t.dir)
}

// replace puts each index in place. One that fails does not keep the others
// back: the error names every folder that failed.
func (t *table) replace(c commit) error {
	var errs []error
	for _, id := range slices.Sorted(maps.Keys(c.Indexes)) {
		dir := t.runDir(id)
		if deleted(dir) {
			continue
		}
		if err := t.writeFile(filepath.Join(dir, indexFile), c.Indexes[id]); err != nil {
			errs = append(errs, fmt.Errorf("the folder %s: %w", dir, err))
		}
	}
	return errors.Join(errs...)
}

// deleted says whether somebody deleted the run of a folder after the commit
// file was written. The record files are there before it, so a run that is only
// new has them. The folder alone says nothing: a Begin makes it again for its
// lock file before it looks for the run.
func deleted(dir string) bool {
	for _, name := range []string{indexFile, recordsDir} {
		if _, err := os.Lstat(filepath.Join(dir, name)); !errors.Is(err, fs.ErrNotExist) {
			return false
		}
	}
	return true
}
