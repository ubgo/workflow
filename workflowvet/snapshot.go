package workflowvet

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// SnapshotFile is the name of a package's snapshot of its payload types, as
// the last release had them.
const SnapshotFile = "workflow.types.json"

// snapshot is a package's workflow.types.json: each payload's shape, by key.
type snapshot map[payloadKey]*shape

// readSnapshot is nil without a file. A key that names no payload was never
// written by the check, and is passed over.
func readSnapshot(dir string) (snapshot, error) {
	b, err := os.ReadFile(filepath.Join(dir, SnapshotFile))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var file map[string]*shape
	if err := json.Unmarshal(b, &file); err != nil {
		return nil, fmt.Errorf("%s: %w", filepath.Join(dir, SnapshotFile), err)
	}
	if file == nil {
		return nil, nil
	}
	s := snapshot{}
	for text, saved := range file {
		if key, err := parseKey(text); err == nil {
			s[key] = saved
		}
	}
	return s, nil
}

func (s snapshot) write(dir string) error {
	file := map[string]*shape{}
	for key, saved := range s {
		file[key.String()] = saved
	}
	b, err := json.MarshalIndent(file, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, SnapshotFile), append(b, '\n'), 0o644)
}

// at lists what a snapshot holds at a key, one shape for each place that wrote it.
func (s snapshot) at(key payloadKey) []*shape {
	var out []*shape
	for n := 1; s[key.atPlace(n)] != nil; n++ {
		out = append(out, s[key.atPlace(n)])
	}
	return out
}

// versions lists the versions of a flow that a snapshot holds.
func (s snapshot) versions(flow string) map[int]bool {
	out := map[int]bool{}
	for key := range s {
		if key.flow == flow && key.version != 0 {
			out[key.version] = true
		}
	}
	return out
}
