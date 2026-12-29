//go:build unix

package filestore

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// TestBeginThatPanicsGivesTheLockBack: a write that panics inside Begin gives
// up the run's lock file, so the run is not held until the process ends
// (design 4.4, the file store twin of journal's
// TestBeginThatPanicsGivesTheHoldBack).
func TestBeginThatPanicsGivesTheLockBack(t *testing.T) {
	ctx := context.Background()
	ok := workflow.NewSignal[int]("ok")
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Wait(ctx, "w", ok) }, workflow.Accepts(ok))
	dir := t.TempDir()
	s := Dir(dir)
	defer s.Close()
	if _, err := workflow.RunInline(ctx, fl, 1, workflow.Store(s), workflow.RunIDOf("r")); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatal(err)
	}
	s.t.rename = func(string, string) error { panic("disk bug") }
	func() {
		defer func() { _ = recover() }()
		_, _ = s.Begin(ctx, journal.BeginRequest{Run: "r", Operator: true, Now: time.Now()})
	}()
	s.t.rename = os.Rename
	other := Dir(dir) // another holder of the folder: it must find the run free
	defer other.Close()
	b, err := other.Begin(ctx, journal.BeginRequest{Run: "r", Operator: true, Now: time.Now()})
	if err != nil {
		t.Fatalf("the run is still held after a Begin that panicked: %v", err)
	}
	if _, err := other.Settle(ctx, b.Lease, journal.Settlement{Run: "r", Abandon: true, Now: time.Now()}); err != nil {
		t.Fatal(err)
	}
}
