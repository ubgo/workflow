//go:build linux

package history_test

import (
	"bytes"
	"errors"
	"os"
	"os/signal"
	"syscall"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/workflowtest"
)

// TestAFailedWriteLeavesNoHalfHistory: the disk gets full in the middle of a history. A
// half file under the name of a whole one would stop the replay gate, and the whole one
// that was there before would be lost. The size limit of the process stands for the full
// disk, so no other test may run beside this one.
func TestAFailedWriteLeavesNoHalfHistory(t *testing.T) {
	be := memory.New()
	id := journal.NewRunID()
	input := append(append([]byte(`"`), bytes.Repeat([]byte("x"), 200_000)...), '"')
	_, err := be.Create(t.Context(), backend.NewRun{ID: id, Flow: "f", Instance: journal.NewInstanceID(), Version: 1,
		Input: input, InputFP: "sha256:00", Codec: journal.JSONCodec, KeyHash: "sha256", Tick: time.Time{}})
	if err != nil {
		t.Fatal(err)
	}
	h, err := history.Read(t.Context(), be, workflow.RunRef{ID: id})
	if err != nil {
		t.Fatal(err)
	}
	for name, write := range map[string]func(dir string) error{
		"WriteLive": func(dir string) error {
			_, err := history.WriteLive(t.Context(), be, dir, []workflow.Definition{})
			return err
		},
		"WriteHistory": func(dir string) error { return workflowtest.WriteHistory(dir, h) },
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			whole := func(when string) {
				t.Helper()
				if hs, err := workflowtest.LoadHistories(dir); err != nil || len(hs) != 1 || !bytes.Equal(hs[0].Input, input) {
					t.Errorf("%s: %d histories, %v; want the whole one", when, len(hs), err)
				}
				if files, err := os.ReadDir(dir); err != nil || len(files) != 1 {
					t.Errorf("%s: files %v, %v; want one", when, files, err)
				}
			}
			if err := write(dir); err != nil {
				t.Fatal(err)
			}
			whole("the first write")
			if err := onFullDisk(t, func() error { return write(dir) }); !errors.Is(err, syscall.EFBIG) {
				t.Fatalf("setting: the write on a full disk: %v, want that it failed", err)
			}
			whole("after a write that failed")
			if err := write(dir); err != nil {
				t.Fatal(err)
			}
			whole("written again")
		})
	}
}

// onFullDisk runs fn while no file of this process may grow above 50,000 bytes.
func onFullDisk(t *testing.T, fn func() error) error {
	t.Helper()
	signal.Ignore(syscall.SIGXFSZ)
	defer signal.Reset(syscall.SIGXFSZ)
	var was syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_FSIZE, &was); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &syscall.Rlimit{Cur: 50_000, Max: was.Max}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &was); err != nil {
			t.Fatal(err)
		}
	}()
	return fn()
}
