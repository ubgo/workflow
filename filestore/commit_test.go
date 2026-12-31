//go:build unix

package filestore

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// TestSeveralRunsAreOneWrite: a reset that cancels a child and a parent's cancel
// change two runs each. The process dies at every rename in
// turn; a fresh store then finds both runs as before the write or both as
// after it, and an error means before.
func TestSeveralRunsAreOneWrite(t *testing.T) {
	ctx, died := context.Background(), errors.New("the process died")
	ok := workflow.NewSignal[int]("ok")
	child := workflow.Define("child", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Wait(ctx, "w", ok) }, workflow.Accepts(ok))
	parent := workflow.Define("parent", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Call(ctx, "c", child, 1) })
	for name, write := range map[string]func(s *Store, lease journal.Lease) ([]journal.Change, error){
		"reset": func(s *Store, l journal.Lease) ([]journal.Change, error) {
			return s.Reset(ctx, "p", l, journal.ResetRequest{From: "c#0"})
		},
		"cancel": func(s *Store, l journal.Lease) ([]journal.Change, error) {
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
			_, err = write(s, b.Lease)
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
// neither a read nor a write of another run goes on, or finishing it would undo a
// later write.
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
	s.t.rename = func(from, to string) error {
		if to == s.t.runDir("a")+"/"+indexFile {
			return full
		}
		return os.Rename(from, to)
	}
	if _, err := s.View(ctx, "a"); !errors.Is(err, full) {
		t.Fatalf("a read went on over an unfinished write: %v", err)
	}
	if _, err := workflow.RunInline(ctx, fl, 1, workflow.Store(s), workflow.RunIDOf("b")); !errors.Is(err, full) {
		t.Fatalf("a write of another run went on over an unfinished one: %v", err)
	}
	s.t.rename = os.Rename
	if v, err := s.View(ctx, "a"); err != nil || v.Status != journal.RunDone {
		t.Fatalf("%v %v", v.Status, err)
	}
	if _, err := os.Stat(dir + "/" + commitFile); !os.IsNotExist(err) {
		t.Fatalf("the commit file is still there: %v", err)
	}
}

// A Begin whose write fails gives the run's lock file back: nothing will
// settle the lease it never saved, so another process may run the run, and
// this one may reset it.
func TestAFailedBeginGivesTheRunBack(t *testing.T) {
	dir := t.TempDir()
	ok := workflow.NewSignal[int]("ok")
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Wait(ctx, "w", ok) }, workflow.Accepts(ok))
	s := Dir(dir)
	_, _ = workflow.RunInline(ctx, fl, 1, workflow.Store(s), workflow.RunIDOf("order-42")) // parks on ok
	full := errors.New("disk full")
	s.t.rename = func(string, string) error { return full }
	if _, err := workflow.RunInline(ctx, fl, 1, workflow.Store(s), workflow.RunIDOf("order-42")); !errors.Is(err, full) {
		t.Fatalf("the write did not fail: %v", err)
	}
	s.t.rename = os.Rename
	if h := s.t.held["order-42"]; h != nil {
		t.Fatalf("the failed Begin kept the run held: %+v", h)
	}
	other := Dir(dir)
	if _, err := workflow.RunInline(ctx, fl, 1, workflow.Store(other), workflow.RunIDOf("order-42")); err != nil &&
		strings.Contains(err.Error(), "another process") {
		t.Fatalf("another process may not run the run: %v", err)
	}
}

func zflow() workflow.Flow[int, int] {
	ok := workflow.NewSignal[int]("ok")
	child := workflow.Define("child", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Wait(ctx, "w", ok) }, workflow.Accepts(ok))
	return workflow.Define("parent", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Call(ctx, "c", child, 1) })
}

// TestAnErrorMeansNothingWasApplied: an error means before, also when the disk fails
// right after the rename that decides.
func TestAnErrorMeansNothingWasApplied(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	s := Dir(dir)
	_, err := workflow.RunInline(ctx, zflow(), 1, workflow.Store(s), workflow.RunIDOf("p"))
	if !errors.Is(err, workflow.ErrWaiting) {
		t.Fatal(err)
	}
	b, err := s.Begin(ctx, journal.BeginRequest{Run: "p", Operator: true, Now: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	early := false
	s.t.rename = func(from, to string) error {
		if fi, err := os.Stat(dir); err == nil && fi.Mode().Perm() == 0o300 {
			early = true
		}
		err := os.Rename(from, to)
		if strings.HasSuffix(to, commitFile) {
			_ = os.Chmod(dir, 0o300) // the folder's sync fails now
		}
		return err
	}
	_, err = s.Reset(ctx, "p", b.Lease, journal.ResetRequest{From: "c#0"})
	_ = os.Chmod(dir, 0o755)
	s.t.rename = os.Rename
	v, verr := s.View(ctx, "p")
	if verr != nil {
		t.Fatal(verr)
	}
	if (err == nil) != (v.Attempt == 2) {
		t.Fatalf("Reset said %v, and the run is on attempt %d", err, v.Attempt)
	}
	if early {
		t.Fatal("an index was replaced before the commit file was sure to last")
	}
}

// One run's write is final from its rename on, and nothing goes on before the
// rename is on the disk.
func TestOneRunThatWasNotSynced(t *testing.T) {
	ctx, s := context.Background(), Dir(t.TempDir())
	if _, err := workflow.RunInline(ctx, zflow(), 1, workflow.Store(s), workflow.RunIDOf("p")); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatal(err)
	}
	run := s.t.runDir("p")
	s.t.rename = func(from, to string) error {
		err := os.Rename(from, to)
		if strings.HasSuffix(to, indexFile) {
			_ = os.Chmod(run, 0o300)
		}
		return err
	}
	send := func() error {
		_, err := s.Deliver(ctx, "p", journal.Record{ID: "other", Output: []byte("1"), At: time.Now()})
		return err
	}
	err := send()
	s.t.rename = os.Rename
	second := send()
	_ = os.Chmod(run, 0o755)
	if err != nil || second == nil {
		t.Fatalf("the write went through and said %v; the next one, over a rename nobody synced, said %v", err, second)
	}
	v, verr := s.View(ctx, "p")
	if verr != nil || len(v.Untaken()) != 1 {
		t.Fatalf("%d signals kept (%v)", len(v.Untaken()), verr)
	}
}

func TestRunsAfterACommit(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	s := Dir(dir)
	committed := false
	s.t.rename = func(from, to string) error {
		if committed && strings.HasSuffix(to, indexFile) {
			return errors.New("the process died")
		}
		committed = committed || strings.HasSuffix(to, commitFile)
		return os.Rename(from, to)
	}
	_, _ = workflow.RunInline(ctx, zflow(), 1, workflow.Store(s), workflow.RunIDOf("p"), workflow.Grace(time.Millisecond))
	_ = s.Close()
	if !committed {
		t.Fatal("setting: no write of several runs was made")
	}
	fresh := Dir(dir)
	list, err := fresh.Runs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fresh.View(ctx, "p"); err != nil {
		t.Fatal(err)
	}
	after, _ := fresh.Runs(ctx)
	if len(after) != len(list) {
		t.Fatalf("Runs lists %v, and after the next read %v", list, after)
	}
}
