package main

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"testing"
)

// The test binary stands in for the program when it is started again below.
func TestMain(m *testing.M) {
	if os.Getenv("QUICKSTART_AS_PROGRAM") != "" {
		main()
		return
	}
	os.Exit(m.Run())
}

func want(t *testing.T, file, got string) {
	t.Helper()
	b, err := os.ReadFile("testdata/" + file)
	if err != nil {
		t.Fatal(err)
	}
	if got != string(b) {
		t.Fatalf("printed:\n%s\n%s says:\n%s", got, file, b)
	}
}

func TestEveryStep(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	var b bytes.Buffer
	if err := run(context.Background(), &b); err != nil {
		t.Fatal(err)
	}
	job, err := os.ReadFile("testdata/job.txt")
	if err != nil {
		t.Fatal(err)
	}
	if b.String() != string(bytes.Repeat(job, 3)) {
		t.Fatalf("printed:\n%s", &b)
	}
}

// The process dies in the middle of the second call; a new process makes that
// call and not the first one, and a third makes none.
func TestKilledAndRunAgain(t *testing.T) {
	dir := t.TempDir()
	start := func(args ...string) (string, error) {
		cmd := exec.Command(os.Args[0], args...)
		cmd.Env = append(os.Environ(), "QUICKSTART_AS_PROGRAM=1", "TMPDIR="+dir)
		b, err := cmd.CombinedOutput()
		return string(b), err
	}
	got, err := start("-crash", "files")
	if err == nil {
		t.Fatal("the first process should have died")
	}
	want(t, "crash.txt", got)
	for _, file := range []string{"continue.txt", "again.txt"} {
		got, err := start("files")
		if err != nil {
			t.Fatal(err, got)
		}
		want(t, file, got)
	}
}
