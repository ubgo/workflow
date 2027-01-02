package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const files = "module.go|package workflow; type Flow[In any] struct{}; func (Flow[In]) Start() {}; func Do() {}; func hidden() {}\n" +
	"recorder/recorder.go|package recorder; import \"github.com/ubgo/workflow/journal\"; func WithInputs() {}; type Run struct { journal.Row; Key string }; type Same = journal.Row\n" +
	"recorder/recorder_test.go|package recorder; func OnlyInATest() {}\n" +
	"journal/row.go|package journal; import \"time\"; type Row struct { Stands int; *time.Timer }; type Plain interface { Close() }\n" +
	"cmd/shop/main.go|package main; func Shop() {}\n"

func TestNamesOfAPage(t *testing.T) {
	const docs, always = "https://pkg.go.dev/github.com/ubgo/workflow", "`MarshalText` and `Do`.\n"
	for name, c := range map[string]struct {
		page, want string // what is said, "" for nothing
	}{
		"all right":              {"[`Do`](" + docs + "#Do), [`recorder.WithInputs`](" + docs + "/recorder@v0.3#WithInputs) and `WithInputs(4)`.", ""},
		"a method":               {"[`Start`](" + docs + "#Flow.Start), `Flow.Start` and `flow.Start`.", ""},
		"of an embedded type":    {"`recorder.Run.Stands`, `Same.Stands` and `Run.Key`.", ""},
		"maybe of another's":     {"`recorder.Run.Reset` is of time.Timer.", ""},
		"a place, no name":       {"[`Do`](" + docs + "#pkg-variables) and [so](" + docs + "#example-Do).", ""},
		"of the page's own code": {"`Pay` and `Pay.Out`:\n```go\nvar Pay = 1\n```", ""},
		"in a block":             {"```go\nrecorder.Inputs()\n```", ""},
		"a file and a path":      {"See recorder.Md.txt, x/recorder.Inputs and example.org/recorder.Inputs.", ""},
		"a link":                 {"Take [this](" + docs + "/recorder#Inputs).", "page.md:2: a link to Inputs of package recorder, which has no such name"},
		"a link to a method":     {"Take [this](" + docs + "#Flow.Stop).", "a link to Flow.Stop of package workflow"},
		"a method with no type":  {"Take [this](" + docs + "#Start).", "a link to Start of package workflow"},
		"a hidden name":          {"Take [this](" + docs + "#hidden).", "a link to hidden"},
		"a package":              {"Take [this](" + docs + "/history).", "a link to package github.com/ubgo/workflow/history, which does not exist"},
		"a link to another":      {"Take [`WithInputs`](" + docs + "#Do).", "the link of WithInputs goes to Do"},
		"in a sentence":          {"Say recorder.Inputs for it.", "recorder.Inputs does not exist"},
		"the second of two":      {"Say recorder.WithInputs, recorder.Inputs.", "recorder.Inputs does not exist"},
		"in a span":              {"Say `recorder.Inputs(4)` for it.", "recorder.Inputs does not exist"},
		"a member":               {"`Plain.Open` is missing.", "Plain.Open does not exist"},
		"a name alone":           {"`Inputs` is missing.", "Inputs is no name of any package"},
		"only in a test":         {"`OnlyInATest` is missing.", "OnlyInATest is no name"},
		"of a command":           {"`Shop` is missing.", "Shop is no name"},
	} {
		t.Run(name, func(t *testing.T) {
			n, out := check(t, always+c.page+"\n", nil)
			if (n > 0) != (c.want != "") || n > 1 || !strings.Contains(out, c.want) {
				t.Errorf("n=%d output=%q, want %q", n, out, c.want)
			}
		})
	}
	old := "[`Do`](" + docs + "#Do), `MarshalText`, `Gone` and recorder.Gone"
	if n, out := check(t, always+old, nil); n != 2 {
		t.Errorf("n=%d output=%q, want both names", n, out)
	}
	if n, out := check(t, old, []string{"page.md"}); n != 1 || !strings.Contains(out, "others.txt: no page names MarshalText") {
		t.Errorf("only the links: n=%d output=%q, want the one that nobody names", n, out)
	}
}

// check runs the tool on one page beside the files.
func check(t *testing.T, page string, onlyLinks []string) (int, string) {
	t.Helper()
	dir := t.TempDir()
	for _, f := range strings.Split(strings.TrimSpace(files), "\n") {
		name, body, _ := strings.Cut(f, "|")
		write(t, filepath.Join(dir, name), body)
	}
	write(t, filepath.Join(dir, "others.txt"), "# of Go\nMarshalText # a method\n")
	write(t, filepath.Join(dir, "page.md"), page)
	var out strings.Builder
	n, err := run(&out, dir, "others.txt", onlyLinks, []string{"page.md"})
	if err != nil {
		t.Fatal(err)
	}
	return n, out.String()
}

func write(t *testing.T, name, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(name), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestNoNameIsAnError(t *testing.T) {
	dir := t.TempDir()
	write(t, filepath.Join(dir, "page.md"), "Nothing here.\n")
	if _, err := run(&strings.Builder{}, dir, "", nil, []string{"page.md"}); err == nil {
		t.Error("a page with no name of ours: want an error")
	}
}
