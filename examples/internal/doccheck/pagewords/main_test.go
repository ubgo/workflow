package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ubgo/workflow/examples/internal/doccheck/page"
)

func TestLimit(t *testing.T) {
	for path, want := range map[string]int{
		"README.md":                       3000,
		"docs/README.md":                  4000,
		"docs/concepts/waiting.md":        4000,
		"docs/start/first-flow.md":        4000,
		"docs/start/workers.md":           3000,
		"docs/reference/errors.md":        0,
		"examples/quickstart/README.md":   500,
		"docs/guides/payment-provider.md": 3000,
	} {
		if got := limit(path); got != want {
			t.Errorf("limit(%s) = %d, want %d", path, got, want)
		}
	}
}

// TestToCutIsNeeded: a page in toCut whose words fit its limit has been cut,
// so its line goes.
func TestToCutIsNeeded(t *testing.T) {
	for path, most := range toCut {
		pages, err := page.Load("../../../..", []string{path})
		if err != nil {
			t.Fatal(err)
		}
		delete(toCut, path)
		usual := limit(path)
		toCut[path] = most
		if n := count(pages[0]); n <= usual {
			t.Errorf("%s has %d words and may have %d: take it out of toCut", path, n, usual)
		}
	}
}

func TestRun(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "examples", "a"), 0o755); err != nil {
		t.Fatal(err)
	}
	write := func(name, body string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("examples/a/README.md", strings.Repeat("word ", 500)+"\n<!-- snippet: x -->\n```go\nnot counted\n```\n")
	var out strings.Builder
	if n, err := run(&out, dir, []string{"."}); n != 0 || err != nil {
		t.Errorf("at the limit: n=%d err=%v output=%q", n, err, out.String())
	}
	write("examples/a/README.md", strings.Repeat("word ", 501))
	n, err := run(&out, dir, []string{"."})
	if n != 1 || err != nil || out.String() != "examples/a/README.md: 501 words, the most is 500\n" {
		t.Errorf("over the limit: n=%d err=%v output=%q", n, err, out.String())
	}
	if _, err := run(&out, dir, nil); err == nil {
		t.Error("no paths: want an error")
	}
}
