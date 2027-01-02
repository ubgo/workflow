//go:build unix

package filestore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ubgo/workflow/journal"
)

// TestAStoppedProcessDoesNotHoldACallForEver: while another process has the folder's
// lock and does not go on, each call ends with its ctx, and Close needs no lock.
func TestAStoppedProcessDoesNotHoldACallForEver(t *testing.T) {
	dir := t.TempDir()
	s := Dir(dir)
	b := must[journal.Begun](t)(s.Begin(ctx, begin("r")))
	other, err := os.OpenFile(filepath.Join(dir, storeLock), os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close() // it lets the calls of a red run go
	if ok, err := tryLock(other); !ok || err != nil {
		t.Fatal(ok, err)
	}
	short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	calls := []func() error{
		func() error { _, err := s.View(short, "r"); return err },
		func() error { return s.Put(short, "r", b.Lease) },
		func() error { _, err := s.Runs(short); return err },
	}
	ended := make(chan error, len(calls))
	for _, call := range calls {
		go func() { ended <- call() }()
	}
	late := time.After(10 * time.Second)
	for range calls {
		select {
		case err := <-ended:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("a call answered %v, want that its time is over", err)
			}
		case <-late:
			t.Fatal("a call still waits for the lock, long after its ctx")
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := other.Close(); err != nil {
		t.Fatal(err)
	}
	if v, err := s.View(short, "r"); err != nil || v.Run != "r" {
		t.Fatalf("a free folder: %v, %v", v.Run, err)
	}
}

// TestARunAtRestIsNotKeptInMemory: the store forgets the files of a run that ended,
// also after somebody read it again.
func TestARunAtRestIsNotKeptInMemory(t *testing.T) {
	s := Dir(t.TempDir())
	defer s.Close()
	b := must[journal.Begun](t)(s.Begin(ctx, begin("r")))
	if len(s.t.cache) != 1 {
		t.Fatalf("%d runs are kept while one runs", len(s.t.cache))
	}
	must[[]journal.Change](t)(s.Settle(ctx, b.Lease, journal.Settlement{Run: "r", Status: journal.RunDone, Output: []byte("1"), Now: time.Unix(2, 0)}))
	if n := len(s.t.cache); n != 0 {
		t.Fatalf("%d runs are kept after the end of the only one", n)
	}
	must[journal.View](t)(s.View(ctx, "r"))
	if n := len(s.t.cache); n != 0 {
		t.Fatalf("%d runs are kept after a read", n)
	}
}

// TestFilesOfCutWritesGo: what a crash in a write left behind is removed when the
// folder and the run are next opened, and nothing else is.
func TestFilesOfCutWritesGo(t *testing.T) {
	dir := t.TempDir()
	first := Dir(dir)
	must[journal.Begun](t)(first.Begin(ctx, begin("r")))
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	run := first.t.runDir("r")
	mine := filepath.Join(dir, "notes.txt")
	left := []string{filepath.Join(dir, ".tmp-1"), filepath.Join(run, ".tmp-2"), filepath.Join(run, recordsDir, ".tmp-3")}
	for _, name := range append([]string{mine}, left...) {
		if err := os.WriteFile(name, []byte("{"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	s := Dir(dir)
	defer s.Close()
	must[journal.View](t)(s.View(ctx, "r"))
	for _, name := range left {
		if _, err := os.Stat(name); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s is still there: %v", filepath.Base(name), err)
		}
	}
	if _, err := os.Stat(mine); err != nil {
		t.Error(err)
	}
}
