package main

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
)

func golden(t *testing.T, file string) string {
	t.Helper()
	b, err := os.ReadFile("testdata/" + file)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestRun(t *testing.T) {
	var b bytes.Buffer
	if err := run(context.Background(), &b); err != nil {
		t.Fatal(err)
	}
	if want := golden(t, "output.txt"); b.String() != want {
		t.Fatalf("printed:\n%s\nwant:\n%s", &b, want)
	}
}

// The page shows what the compiler says about two mistakes.
func TestWhatTheCompilerRefuses(t *testing.T) {
	for _, name := range []string{"plain-ctx", "timeout-ctx"} {
		out, err := exec.Command("go", "build", "-o", os.DevNull, "./testdata/"+name).CombinedOutput()
		if err == nil {
			t.Fatalf("%s built", name)
		}
		if want := strings.TrimSpace(golden(t, name+".txt")); !strings.Contains(string(out), want) {
			t.Fatalf("%s: the compiler said:\n%s\nwant:\n%s", name, out, want)
		}
	}
}
