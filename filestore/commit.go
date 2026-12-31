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
		return fmt.Errorf("filestore: finishing an earlier write: %w", err)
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

func (t *table) replace(c commit) error {
	for _, id := range slices.Sorted(maps.Keys(c.Indexes)) {
		if err := t.writeFile(filepath.Join(t.runDir(id), indexFile), c.Indexes[id]); err != nil {
			return err
		}
	}
	return nil
}
