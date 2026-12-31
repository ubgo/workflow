package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// snippet:table
// oneFile is a journal.Table that keeps every run in one JSON file. It is for
// one process.
type oneFile struct {
	mu   sync.Mutex
	path string
}

// Update runs fn and saves every run it touched, all or none.
func (f *oneFile) Update(ctx context.Context, fn func(tx journal.Tx) error) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	runs := oneFileTx{}
	b, err := os.ReadFile(f.path)
	if err == nil {
		err = json.Unmarshal(b, &runs)
	}
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err := fn(runs); err != nil {
		return err // nothing was written
	}
	if b, err = json.Marshal(runs); err != nil {
		return err
	}
	if err := os.WriteFile(f.path+".new", b, 0o600); err != nil {
		return err
	}
	return os.Rename(f.path+".new", f.path) // the old file or the new one; a power cut needs a Sync before
}

// oneFileTx is what one Update may touch: the runs, by id.
type oneFileTx map[journal.RunID]*journal.RunState

func (tx oneFileTx) Run(id journal.RunID) (*journal.RunState, error) { return tx[id], nil }

func (tx oneFileTx) Create(st *journal.RunState) error {
	tx[st.Run] = st
	return nil
}

// snippet:end

func ownStore(ctx context.Context, w io.Writer, dir string) error {
	hello := workflow.Define("hello", func(ctx workflow.Ctx, name string) (string, error) {
		return workflow.Run(ctx, "greet", func(context.Context) (string, error) {
			fmt.Fprintln(w, "greeting", name)
			return "hello " + name, nil
		})
	})
	// snippet:table-use
	for range 2 {
		store := journal.NewStore(&oneFile{path: filepath.Join(dir, "runs.json")}, journal.StoreOptions{})
		out, err := workflow.RunInline(ctx, hello, "bob", workflow.Store(store), workflow.RunIDOf("hello-bob"))
		if err != nil {
			return err
		}
		fmt.Fprintln(w, out)
	}
	// snippet:end
	return nil
}
