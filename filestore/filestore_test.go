//go:build unix

package filestore

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

var ctx = context.Background()

func begin(run string) journal.BeginRequest {
	return journal.BeginRequest{Run: journal.RunID(run), Flow: "f", Version: 1, Input: []byte("1"), InputFP: "x", KeyHash: "sha256", Now: time.Unix(1, 0)}
}

func must[T any](t *testing.T) func(T, error) T {
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

const (
	holdEnv  = "FILESTORE_TEST_HOLD"
	holdsRun = "holds the run"
)

// holding keeps the holder's store reachable: a store the garbage collector
// takes closes its lock files with it, and the run is free again.
var holding *Store

// Another process holds a run: nobody else may take it, anybody may send to
// it, and when that process is killed the run is free.
func TestOneProcessPerRun(t *testing.T) {
	if dir := os.Getenv(holdEnv); dir != "" {
		holding = Dir(dir)
		must[journal.Begun](t)(holding.Begin(ctx, begin("r")))
		runtime.GC() // the store above stays reachable, so its lock stays held
		fmt.Println(holdsRun)
		_, _ = io.Copy(io.Discard, os.Stdin) // until it is killed, or its parent is gone
		return
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestOneProcessPerRun$")
	cmd.Env = append(os.Environ(), holdEnv+"="+dir)
	in := must[io.WriteCloser](t)(cmd.StdinPipe()) // open for as long as the other process shall live
	defer func() { _ = in.Close() }()
	out := must[io.ReadCloser](t)(cmd.StdoutPipe())
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill() }()
	late := time.AfterFunc(time.Minute, func() { _ = cmd.Process.Kill() }) // which ends what is read below
	for said := bufio.NewScanner(out); ; {
		if !said.Scan() {
			t.Fatal("the other process never took the run")
		}
		if said.Text() == holdsRun {
			break
		}
	}
	late.Stop()
	s := Dir(dir)
	if _, err := s.Begin(ctx, begin("r")); !errors.Is(err, journal.ErrLeaseLost) || !strings.Contains(err.Error(), "another process") {
		t.Fatalf("a run another process holds: %v", err)
	}
	if _, err := s.Deliver(ctx, "r", journal.Record{ID: "go", Output: []byte("1")}); err != nil {
		t.Fatalf("a signal to it: %v", err)
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait() // killed, as asked
	b := must[journal.Begun](t)(s.Begin(ctx, begin("r")))
	if b.Count != 1 {
		t.Fatalf("the signal is gone: %+v", b)
	}
}

// What a crash leaves between the record files and the index changes nothing,
// and the next write goes through.
func TestACrashBetweenFiles(t *testing.T) {
	dir := t.TempDir()
	s := Dir(dir)
	b := must[journal.Begun](t)(s.Begin(ctx, begin("r")))
	rec := journal.Record{Key: "a#0", ID: "a", Kind: journal.KindRun, Status: journal.StatusRunning, Attempt: 1}
	if err := s.Put(ctx, "r", b.Lease, rec); err != nil {
		t.Fatal(err)
	}
	records := filepath.Join(dir, "r", recordsDir)
	for name, text := range map[string]string{"2.json": `{"rev":2,"record":{"key":"b#0"}}`, "3.json": `{"rev`, ".tmp-1": "x"} {
		if err := os.WriteFile(filepath.Join(records, name), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = Dir(dir)
	b = must[journal.Begun](t)(s.Begin(ctx, begin("r")))
	rec.Status = journal.StatusDone
	if err := s.Put(ctx, "r", b.Lease, rec); err != nil {
		t.Fatal(err)
	}
	v := must[journal.View](t)(Dir(dir).View(ctx, "r"))
	if len(v.Records) != 1 || v.Records[0].Status != journal.StatusDone {
		t.Fatalf("%+v", v.Records)
	}
}

func TestRunsAndNames(t *testing.T) {
	dir := t.TempDir()
	s := Dir(filepath.Join(dir, "not", "there"))
	if ids := must[[]journal.RunID](t)(s.Runs(ctx)); len(ids) != 0 {
		t.Fatal(ids)
	}
	if _, err := s.Begin(ctx, journal.BeginRequest{Run: "none", Operator: true}); !errors.Is(err, journal.ErrNotFound) {
		t.Fatal(err)
	}
	long := strings.Repeat("a/", 120)
	names := []string{"deploy/42", "..", ".hidden", long + "1", long + "2", "a:b@c=d+e"}
	for _, n := range names {
		must[journal.Begun](t)(s.Begin(ctx, begin(n)))
	}
	ids := must[[]journal.RunID](t)(s.Runs(ctx))
	if len(ids) != len(names) {
		t.Fatalf("%d of %d runs: %q", len(ids), len(names), ids)
	}
	if v := must[journal.View](t)(s.View(ctx, journal.RunID(long+"2"))); v.Run != journal.RunID(long+"2") {
		t.Fatal(v.Run)
	}
	outside := must[[]os.DirEntry](t)(os.ReadDir(dir))
	if len(outside) != 1 {
		t.Fatalf("a run id left the folder: %v", outside)
	}
}

func TestDamageIsNamed(t *testing.T) {
	dir := t.TempDir()
	s := Dir(dir)
	must[journal.Begun](t)(s.Begin(ctx, begin("ok"))) // a sound run, which a damaged one never hides
	b := must[journal.Begun](t)(s.Begin(ctx, begin("r")))
	if err := s.Put(ctx, "r", b.Lease, journal.Record{Key: "a#0", Kind: journal.KindRun}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "r", recordsDir, "1.json"), []byte("{"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Dir(dir).View(ctx, "r"); err == nil || !strings.Contains(err.Error(), "run r, record file 1") {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "r", indexFile), []byte("{"), 0o644); err != nil {
		t.Fatal(err)
	}
	ids, err := Dir(dir).Runs(ctx)
	var d *DamagedError
	if !errors.As(err, &d) || len(d.Folders) != 1 || d.Folders[0] != "r" || slices.Contains(ids, "r") || !slices.Contains(ids, "ok") {
		t.Fatalf("a broken run: %v, listed %v", err, ids)
	}
}

// A run that a newer release saved is named, and not written.
func TestARunOfANewerReleaseStaysAsItIs(t *testing.T) {
	dir := t.TempDir()
	first := Dir(dir)
	b := must[journal.Begun](t)(first.Begin(ctx, begin("r")))
	if _, err := first.Settle(ctx, b.Lease, journal.Settlement{Run: "r", Status: journal.RunFailed}); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "r", indexFile)
	was, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	newer := strings.Replace(string(was), `"schema":1`, `"schema":2,"later":"x"`, 1)
	if newer == string(was) {
		t.Fatalf("setting: the file has no format: %s", was)
	}
	if err := os.WriteFile(file, []byte(newer), 0o600); err != nil {
		t.Fatal(err)
	}
	for what, do := range map[string]func(s *Store) error{
		"View":  func(s *Store) error { _, err := s.View(ctx, "r"); return err },
		"Begin": func(s *Store) error { _, err := s.Begin(ctx, begin("r")); return err },
		"Operator": func(s *Store) error {
			_, err := s.Begin(ctx, journal.BeginRequest{Run: "r", Operator: true})
			return err
		},
		"Runs": func(s *Store) error { _, err := s.Runs(ctx); return err },
	} {
		if err := do(Dir(dir)); err == nil || !strings.Contains(err.Error(), "format 2") {
			t.Errorf("%s: %v, want that a newer release saved it", what, err)
		}
	}
	if now, err := os.ReadFile(file); err != nil || string(now) != newer {
		t.Errorf("the file was written: %s, %v", now, err)
	}
}

// What a run saves is for the user of the program alone.
func TestOnlyTheUserReadsARun(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "runs")
	store := Dir(dir)
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		return workflow.Run(ctx, "a", func(context.Context) (int, error) { return 1, nil })
	})
	if _, err := workflow.RunInline(ctx, fl, 1, workflow.Store(store), workflow.RunIDOf("r")); err != nil {
		t.Fatal(err)
	}
	seen := 0
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		if seen++; fi.Mode().Perm()&0o077 != 0 {
			t.Errorf("%s has the mode %v", path, fi.Mode().Perm())
		}
		return nil
	})
	if err != nil || seen < 4 {
		t.Fatalf("%d files and folders, %v", seen, err)
	}
}

// Close of a store that held nothing, and a second Close, do nothing. The store can be
// used after it, and takes up the run it held.
func TestCloseTwiceAndBeforeUse(t *testing.T) {
	s := Dir(t.TempDir())
	for range 2 {
		for range 2 {
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
		}
		must[journal.Begun](t)(s.Begin(ctx, begin("r")))
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}
