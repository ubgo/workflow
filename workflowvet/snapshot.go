package workflowvet

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// SnapshotFile is the name of a package's snapshot of its payload types, as
// the last release had them.
const SnapshotFile = "workflow.types.json"

// snapshot is a package's workflow.types.json: each payload's shape, by key.
type snapshot map[string]*shape

func readSnapshot(dir string) (snapshot, error) {
	b, err := os.ReadFile(filepath.Join(dir, SnapshotFile))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var s snapshot
	if err := json.Unmarshal(b, &s); err != nil {
		return nil, fmt.Errorf("%s: %w", filepath.Join(dir, SnapshotFile), err)
	}
	return s, nil
}

func (s snapshot) write(dir string) error {
	b, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, SnapshotFile), append(b, '\n'), 0o644)
}

// at lists what a snapshot holds at a key, one shape for each place that wrote it.
func (s snapshot) at(key string) []*shape {
	var out []*shape
	for n := 1; s[numbered(key, n)] != nil; n++ {
		out = append(out, s[numbered(key, n)])
	}
	return out
}

// versions lists the versions of a flow that a snapshot holds.
func (s snapshot) versions(flow string) map[int]bool {
	out := map[int]bool{}
	for key := range s {
		rest, ok := strings.CutPrefix(key, flow+" v")
		if !ok {
			continue
		}
		number, _, _ := strings.Cut(rest, " ")
		if v, err := strconv.Atoi(number); err == nil {
			out[v] = true
		}
	}
	return out
}

// numbered is the key of the n-th place that writes a payload.
func numbered(key string, n int) string {
	if n == 1 {
		return key
	}
	return fmt.Sprintf("%s#%d", key, n)
}
