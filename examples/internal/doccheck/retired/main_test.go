package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/ubgo/workflow/examples/internal/doccheck/page"
)

func sample(t *testing.T) list {
	t.Helper()
	l, err := parse("# made up\nPushJob\nworkflow.Step\n", "a run is copied => a run is moved\n")
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestHits(t *testing.T) {
	l := sample(t)
	for text, want := range map[string][]string{
		"Call `PushJob` twice: PushJob.":         {"PushJob"},
		"c.PushJob(ctx, job)":                    {"PushJob"},
		"A `workflow.Step` with a name":          {"workflow.Step"},
		"Step 1, a Step, `other.Step`":           nil,
		"PushJobs, RePushJob, doPushJob":         nil,
		"workflow.StepName":                      nil,
		"In v0.2 this was PushJob.":              nil,
		"It was new in v0.2. Call PushJob now.":  {"PushJob"},
		"**Old in v0.2.** Call PushJob now.":     {"PushJob"},
		"| v0.2. It had | PushJob |":             nil,
		"After that, `a run` is Copied to disk.": {`"a run is copied": a run is moved`},
	} {
		if got := l.hits(text); !reflect.DeepEqual(got, want) {
			t.Errorf("hits(%q) = %q, want %q", text, got, want)
		}
	}
}

func TestRun(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	md := write("a.md", "Fine.\n\n```go\nc.PushJob()\n```\n")
	src := write("a.go", "package a\n\n/* One line.\nPushJob is here. */\nfunc PushJob() string { return \"PushJob\" } // not PushJob\n")
	moved := write("old.md", page.Old+".\nPushJob\n")
	var out strings.Builder
	n, err := sample(t).run(&out, []string{md, src, moved})
	if err != nil {
		t.Fatal(err)
	}
	want := md + ":4: PushJob\n" + src + ":4: PushJob\n" + src + ":5: PushJob\n"
	if n != 3 || out.String() != want {
		t.Errorf("n=%d output:\n%swant:\n%s", n, out.String(), want)
	}
	if _, err := sample(t).run(&out, nil); err == nil {
		t.Error("no files: want an error")
	}
}

// TestLists: the lists of the repository parse, and each entry finds itself.
func TestLists(t *testing.T) {
	l, err := parse(namesFile, phrasesFile)
	if err != nil {
		t.Fatal(err)
	}
	for n := range l.names {
		if got := l.hits("a " + n + " b"); len(got) == 0 || got[0] != n {
			t.Errorf("%s finds %q", n, got)
		}
	}
	for _, p := range l.phrases {
		if len(l.hits(p.text)) == 0 {
			t.Errorf("%q finds nothing", p.text)
		}
	}
	for _, bad := range [][2]string{{"", "a => b"}, {"A", ""}, {"A", "no arrow"}} {
		if _, err := parse(bad[0], bad[1]); err == nil {
			t.Errorf("parse(%q, %q): want an error", bad[0], bad[1])
		}
	}
}
