//go:build unix

package filestore

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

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

const holdEnv = "FILESTORE_TEST_HOLD"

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
		if err := os.WriteFile(filepath.Join(dir, "holding"), nil, 0o644); err != nil {
			t.Fatal(err)
		}
		for { // until it is killed: a bare select {} would end the process as a deadlock, and drop the lock
			time.Sleep(time.Hour)
		}
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestOneProcessPerRun$")
	cmd.Env = append(os.Environ(), holdEnv+"="+dir)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill() }()
	for i := 0; ; i++ {
		if _, err := os.Stat(filepath.Join(dir, "holding")); err == nil {
			break
		}
		if i > 1000 {
			t.Fatal("the other process never took the run")
		}
		time.Sleep(10 * time.Millisecond)
	}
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
	if ids := must[[]journal.RunID](t)(s.Runs()); len(ids) != 0 {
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
	ids := must[[]journal.RunID](t)(s.Runs())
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
	must[journal.Begun](t)(s.Begin(ctx, begin("ok"))) // a sound run, which a damaged one never hides (M5 note 11)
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
	ids, err := Dir(dir).Runs()
	var d *DamagedError
	if !errors.As(err, &d) || len(d.Folders) != 1 || d.Folders[0] != "r" || slices.Contains(ids, "r") || !slices.Contains(ids, "ok") {
		t.Fatalf("a broken run: %v, listed %v", err, ids)
	}
}
