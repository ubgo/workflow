package main

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	var b bytes.Buffer
	if err := run(t.Context(), &b); err != nil {
		t.Fatal(err)
	}
	if want := "alice: please pay 40 EUR\nbob: please pay 15 EUR\nsent\n"; b.String() != want {
		t.Fatalf("printed:\n%s", &b)
	}
}

// vet builds the tool and returns a call of it: what it prints, with the paths
// of this folder left out, and its exit code.
func vet(t *testing.T) func(args ...string) (string, int) {
	t.Helper()
	const tool = "github.com/ubgo/workflow/workflowvet/cmd/workflowvet"
	if err := exec.Command("go", "list", tool).Run(); err != nil {
		t.Skip("workflowvet is not in this workspace")
	}
	bin := filepath.Join(t.TempDir(), "workflowvet")
	if out, err := exec.Command("go", "build", "-o", bin, tool).CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	here, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	return func(args ...string) (string, int) {
		out, err := exec.Command(bin, args...).CombinedOutput()
		if exit := (*exec.ExitError)(nil); err != nil && !errors.As(err, &exit) {
			t.Fatal(err)
		}
		return strings.ReplaceAll(string(out), here+"/testdata/", ""), exitCode(err)
	}
}

func exitCode(err error) int {
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return exit.ExitCode()
	}
	return 0
}

func file(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// TestTool holds the tool to what the page says it prints.
func TestTool(t *testing.T) {
	tool := vet(t)
	for _, c := range []struct {
		dir, says string
		code      int
	}{
		{".", "", 0},
		{"./testdata/friday", "friday.txt", 0},
		{"./testdata/errors", "errors.txt", 1},
		{"./testdata/release1", "", 0},
		{"./testdata/release2", "release2.txt", 1},
	} {
		want := ""
		if c.says != "" {
			want = file(t, c.says)
		}
		if out, code := tool(c.dir); out != want || code != c.code {
			t.Errorf("%s: exit code %d, printed:\n%s", c.dir, code, out)
		}
	}
}

// TestSnapshot takes the steps of the page on a copy: the first snapshot, the
// refusal to write over a break, and the break accepted by name.
func TestSnapshot(t *testing.T) {
	tool := vet(t)
	dir := "testdata/copy" // inside this module, so that its imports are found
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	put := func(from string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte(file(t, from)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	put("release1/main.go")
	if out, code := tool("-types-update", "./"+dir); code != 0 {
		t.Fatalf("exit code %d: %s", code, out)
	}
	first := file(t, "copy/workflow.types.json")
	if first != file(t, "release1/workflow.types.json") || first != file(t, "release2/workflow.types.json") {
		t.Errorf("the snapshot is now:\n%s", first)
	}
	put("release2/main.go")
	if out, code := tool("-types-update", "./"+dir); code != 1 || file(t, "copy/workflow.types.json") != first {
		t.Errorf("a break was written: exit code %d: %s", code, out)
	}
	if out, code := tool("-types-update", "-accept", "bill v1 out,bill v1 result write", "./"+dir); code != 0 {
		t.Errorf("exit code %d: %s", code, out)
	}
	if out, code := tool("./" + dir); code != 0 {
		t.Errorf("exit code %d: %s", code, out)
	}
}
