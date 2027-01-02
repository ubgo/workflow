package hostkit

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/ubgo/workflow/journal"
)

// SaveHistory writes h into dir, which it makes if need be, as
// "order.v2.<name>.json". workflowtest and engine/history both write with it, so a folder
// that both fill has one kind of names. name tells the runs of a flow and version apart,
// such as the instance id. The run's older attempts are left out: a replay never reads them.
//
// The file has real inputs and results, which are for no other user: its mode is 0600, and
// that of a new dir 0700. It is written beside its name and then renamed, so a write that
// fails, on a full disk for one, leaves no half history and keeps the file that was there.
// A process that is killed in between leaves a file .history-*, which no replay reads.
// With keep a file that is there stays as it is; of two that save one at the same moment,
// the last stays.
func SaveHistory(dir, name string, h journal.View, keep bool) error {
	h.Past, h.Page = nil, nil
	b, err := json.MarshalIndent(h, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	file := filepath.Join(dir, fmt.Sprintf("%s.v%d.%s.json", h.Flow, h.Pin, name))
	if keep {
		if _, err := os.Lstat(file); !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	f, err := os.CreateTemp(dir, ".history-*") // with the mode 0600; no reader of *.json takes it
	if err != nil {
		return err
	}
	_, err = f.Write(append(b, '\n'))
	if err = errors.Join(err, f.Close()); err == nil {
		err = os.Rename(f.Name(), file)
	}
	if err != nil {
		return errors.Join(err, os.Remove(f.Name()))
	}
	return nil
}
