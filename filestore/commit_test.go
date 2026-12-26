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

// TestSeveralRunsAreOneWrite: a reset that cancels a child, a parent's cancel
// and a child's end change two runs each. The process dies at every rename in
// turn; a fresh store then finds both runs as before the write or both as
// after it, and an error means before.
func TestSeveralRunsAreOneWrite(t *testing.T) {
	ctx, died := context.Background(), errors.New("the process died")
	ok := workflow.NewSignal[int]("ok")
	child := workflow.Define("child", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Wait(ctx, "w", ok) }, workflow.Accepts(ok))
	parent := workflow.Define("parent", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Call(ctx, "c", child, 1) })
	for name, write := range map[string]func(s *Store, lease journal.Lease) error{
		"reset": func(s *Store, l journal.Lease) error {
			return s.Reset(ctx, "p", l, journal.ResetRequest{From: "c#0"})
		},
		"cancel": func(s *Store, l journal.Lease) error {
			return s.Settle(ctx, l, journal.Settlement{Run: "p", Status: journal.RunCancelled, Now: time.Now()})
		},
	} {
		before, after := 0, 0
		for at := 1; ; at++ {
			dir := t.TempDir()
			s := Dir(dir)
			if _, err := workflow.RunInline(ctx, parent, 1, workflow.Store(s), workflow.RunIDOf("p")); !errors.Is(err, workflow.ErrWaiting) {
				t.Fatal(err)
			}
			was, err := s.View(ctx, "p")
			if err != nil {
				t.Fatal(err)
			}
			b, err := s.Begin(ctx, journal.BeginRequest{Run: "p", Operator: true, Now: time.Now()})
			if err != nil {
				t.Fatal(err)
			}
			n := 0
			s.t.rename = func(from, to string) error {
				if n++; n >= at {
					return died
				}
				return os.Rename(from, to)
			}
			err = write(s, b.Lease)
			if cerr := s.Close(); cerr != nil {
				t.Fatal(cerr)
			}
			fresh := Dir(dir)
			p, perr := fresh.View(ctx, "p")
			c, cerr := fresh.View(ctx, was.Children[0].Run)
			if perr != nil || cerr != nil {
				t.Fatalf("%s, dead at rename %d: %v %v", name, at, perr, cerr)
			}
			moved := p.Attempt > was.Attempt || p.Status == journal.RunCancelled
			if cancelled := c.Status == journal.RunCancelled; moved != cancelled {
				t.Fatalf("%s, dead at rename %d: the parent is %s (attempt %d) and its child %s", name, at, p.Status, p.Attempt, c.Status)
			}
			if err != nil && moved {
				t.Fatalf("%s, dead at rename %d: it reported %v and was written", name, at, err)
			}
			if moved {
				after++
			} else {
				before++
			}
			if n < at { // nothing failed: every rename had its turn
				break
			}
		}
		if before < 2 || after < 3 { // the commit file, then each index, then none
			t.Errorf("%s: %d deaths left the old state and %d the new one", name, before, after)
		}
	}
}

// TestAnUnfinishedWriteHoldsTheStore: while a commit file cannot be finished,
// no later write may go on, or finishing it would undo that write.
func TestAnUnfinishedWriteHoldsTheStore(t *testing.T) {
	ctx, full := context.Background(), errors.New("disk full")
	dir := t.TempDir()
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) { return 7, nil })
	s := Dir(dir)
	if _, err := workflow.RunInline(ctx, fl, 1, workflow.Store(s), workflow.RunIDOf("a")); err != nil {
		t.Fatal(err)
	}
	index, err := os.ReadFile(s.t.runDir("a") + "/" + indexFile)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dir+"/"+commitFile, append(append([]byte(`{"indexes":{"a":`), index...), "}}"...), 0o644); err != nil {
		t.Fatal(err)
	}
	s.t.rename = func(string, string) error { return full }
	if _, err := s.View(ctx, "a"); !errors.Is(err, full) {
		t.Fatalf("the store went on over an unfinished write: %v", err)
	}
	s.t.rename = os.Rename
	if v, err := s.View(ctx, "a"); err != nil || v.Status != journal.RunDone {
		t.Fatalf("%v %v", v.Status, err)
	}
	if _, err := os.Stat(dir + "/" + commitFile); !os.IsNotExist(err) {
		t.Fatalf("the commit file is still there: %v", err)
	}
}
