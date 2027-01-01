//go:build unix

package filestore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// edits are the ways to change one value of a JSON text so that it is still JSON: each
// value that is in it, at any depth, taken out or put in another kind.
func edits(t *testing.T, text []byte, yield func(what string, edited []byte)) {
	var whole any
	if err := json.Unmarshal(text, &whole); err != nil {
		t.Fatal(err)
	}
	say := func(what string) {
		b, err := json.Marshal(whole)
		if err != nil {
			t.Fatal(err)
		}
		yield(what, b)
	}
	others := []any{nil, map[string]any{}, map[string]any{"0": nil}, []any{nil}, -1, "x"}
	var walk func(at string, v any, set func(any))
	walk = func(at string, v any, set func(any)) {
		for _, o := range others {
			set(o)
			say(fmt.Sprintf("%s = %v", at, o))
		}
		set(v)
		switch v := v.(type) {
		case map[string]any:
			for k, x := range v {
				delete(v, k)
				say(at + "." + k + " is gone")
				v[k] = x
				walk(at+"."+k, x, func(n any) { v[k] = n })
			}
		case []any:
			for i, x := range v {
				walk(fmt.Sprintf("%s[%d]", at, i), x, func(n any) { v[i] = n })
			}
		}
	}
	walk("", whole, func(n any) { whole = n })
}

// aRunOfEveryShape leaves run p in dir: with an old attempt, a child that still runs, a
// signal that was taken and one that waits.
func aRunOfEveryShape(t *testing.T, dir string) {
	ctx, ok := context.Background(), workflow.NewSignal[int]("ok")
	kid := workflow.Define("kid", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Wait(ctx, "w", ok) }, workflow.Accepts(ok))
	say := func(context.Context) (int, error) { return 1, nil }
	top := workflow.Define("top", func(ctx workflow.Ctx, _ int) (int, error) {
		if _, err := workflow.Run(ctx, "a", say); err != nil {
			return 0, err
		}
		if _, err := workflow.Wait(ctx, "go", ok); err != nil {
			return 0, err
		}
		if _, err := workflow.Run(ctx, "b", say); err != nil {
			return 0, err
		}
		return workflow.Call(ctx, "c", kid, 1)
	}, workflow.Accepts(ok))
	s := Dir(dir)
	defer s.Close()
	for i, more := range [][]workflow.InlineOption{nil, nil, {workflow.ResetFrom("b#0")}} {
		if i == 1 {
			for range 2 {
				sig := journal.Record{ID: "ok", Kind: journal.KindSignal, Output: []byte("1"), At: time.Now()}
				if _, err := s.Deliver(ctx, "p", sig); err != nil {
					t.Fatal(err)
				}
			}
		}
		if _, err := workflow.RunInline(ctx, top, 1, append(more, workflow.Store(s), workflow.RunIDOf("p"))...); !errors.Is(err, workflow.ErrWaiting) {
			t.Fatal(i, err)
		}
	}
}

// Somebody edits a file of a run, and it is still JSON. Whatever they changed, the store
// answers with what it can read or with an error, and never panics.
func TestAnEditedFileNeverPanics(t *testing.T) {
	base := t.TempDir()
	aRunOfEveryShape(t, base)
	var files []string
	if err := filepath.WalkDir(base, func(path string, e os.DirEntry, err error) error {
		if err == nil && strings.HasSuffix(path, ".json") {
			files = append(files, path)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	seen := 0
	for _, file := range files {
		was, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		name, err := filepath.Rel(base, file)
		if err != nil {
			t.Fatal(err)
		}
		edits(t, was, func(what string, edited []byte) {
			seen++
			dir := t.TempDir()
			if err := os.CopyFS(dir, os.DirFS(base)); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, name), edited, 0o600); err != nil {
				t.Fatal(err)
			}
			useIt(t, dir, name+what)
		})
	}
	if seen < 1000 {
		t.Errorf("setting: only %d edits of %d files", seen, len(files))
	}
}

// useIt reads run p and its child, resets p and works on it.
func useIt(t *testing.T, dir, what string) {
	ctx, s, now := context.Background(), Dir(dir), time.Now()
	doing := ""
	defer func() {
		if p := recover(); p != nil {
			t.Errorf("%s: %s panics: %v", what, doing, p)
		}
		_ = s.Close()
	}()
	doing = "Runs"
	ids, _ := s.Runs(ctx)
	for _, id := range ids {
		doing = "View"
		v, err := s.View(ctx, id)
		if err != nil {
			continue
		}
		doing = "PlanReset"
		_, _ = journal.PlanReset(v, journal.ResetRequest{From: journal.FromStart}, func(id journal.RunID) (journal.View, error) { return s.View(ctx, id) })
	}
	doing = "Begin"
	b, err := s.Begin(ctx, journal.BeginRequest{Run: "p", Operator: true, Now: now})
	if err != nil {
		return
	}
	doing = "Reset"
	_, _ = s.Reset(ctx, "p", b.Lease, journal.ResetRequest{From: journal.FromStart, Now: now})
}

// What is wrong is said, with the run and the file.
func TestAnEditedFileIsNamed(t *testing.T) {
	for name, c := range map[string]struct {
		file, from, to, says string
	}{
		"fewer old attempts than files": {"p/run.json", `"pastRevs":[[`, `"pastRevs":[],"was":[[`, "run p: it has 1 old attempts, and the record files of 0"},
		"an empty old attempt":          {"p/run.json", `"past":[{`, `"past":[null],"was":[{`, "run p: its old attempt 1 is empty"},
		"an empty group":                {"p/run.json", `"groups":{"c#0":`, `"groups":{"c#0":null},"was":{"c#0":`, "run p: the group of call c#0 is empty"},
		"no such status":                {"p/run.json", `"status":"waiting"`, `"status":"wating"`, `run p: there is no status "wating"`},
		"another record in its place":   {"p/records/*.json", `"rev":`, `"rev":9`, "it holds record 9"},
		"an empty commit":               {".commit", "", "null", "finishing an earlier write"},
		"a commit of an empty run":      {".commit", "", `{"indexes":{"p":null}}`, `under run p it has run ""`},
	} {
		dir := t.TempDir()
		aRunOfEveryShape(t, dir)
		paths := []string{filepath.Join(dir, c.file)}
		if strings.Contains(c.file, "*") { // which numbers are left depends on what was saved since
			var err error
			if paths, err = filepath.Glob(paths[0]); err != nil || len(paths) == 0 {
				t.Fatalf("%s: setting: files %v, %v", name, paths, err)
			}
		}
		for _, path := range paths {
			was, err := os.ReadFile(path)
			if err != nil && c.from != "" {
				t.Fatal(err)
			}
			edited := strings.Replace(string(was), c.from, c.to, 1)
			if edited == string(was) {
				t.Fatalf("%s: setting: no %s in %s", name, c.from, was)
			}
			if err := os.WriteFile(path, []byte(edited), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		s := Dir(dir)
		if _, err := s.View(t.Context(), "p"); err == nil || !strings.Contains(err.Error(), c.says) {
			t.Errorf("%s: %v, want %q", name, err, c.says)
		}
		_ = s.Close()
	}
}

// Of two damaged groups, and of two indexes under a wrong run, the same one is named each time.
func TestTheSameDamageHasTheSameText(t *testing.T) {
	for range 50 {
		if _, err := readIndex([]byte(`{"run":"r","instance":"i","firstInstance":"i","generation":1,"attempt":1,"status":"queued","groups":{"b#0":null,"a#0":null}}`)); err == nil || !strings.Contains(err.Error(), "call a#0 is empty") {
			t.Fatalf("two empty groups: %v, want a#0", err)
		}
		if _, err := readCommit([]byte(`{"indexes":{"b":{"run":"x"},"a":{"run":"x"}}}`)); err == nil || !strings.Contains(err.Error(), "under run a ") {
			t.Fatalf("two wrong indexes: %v, want that of a", err)
		}
	}
}
