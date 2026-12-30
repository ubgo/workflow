package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/ubgo/workflow/examples/internal/doccheck/page"
)

func TestCheck(t *testing.T) {
	for name, c := range map[string]struct {
		in   string
		want []int
	}{
		"good":                     {"| a | b |\n|---|:-:|\n| 1 | 2 |\n\n| not a table |\n", nil},
		"no outer bars":            {"a | b\n--|--\n1 | 2\n", nil},
		"an empty cell":            {"| a | b |\n|---|---|\n| 1 | |\n| | 2 |\n", nil},
		"a cell too many":          {"| a | b |\n|---|---|\n| 1 | 2 | 3 |\n", []int{3}},
		"a cell too few":           {"| a | b |\n|---|---|\n| 1 |\n", []int{3}},
		"a bar in a code span":     {"| a | b |\n|---|---|\n| `x|y` | 2 |\n", []int{3}},
		"an escaped bar":           {"| a | b |\n|---|---|\n| `x\\|y` | 2 |\n", nil},
		"a header of another size": {"| a |\n|---|---|\n| 1 | 2 |\n", []int{2}},
		"five words":               {"| a |\n|---|\n| one two three four five |\n", []int{3}},
		"five words in the header": {"| one two three four five |\n|---|\n| 1 |\n", []int{1}},
		"a link counts its text":   {"| a |\n|---|\n| [one two](x.md \"a b c d e\") three four |\n", nil},
		"in a fence":               {"```\n| a | b |\n|---|---|\n| 1 |\n```\n", nil},
		"a rule between lines":     {"text\n\n---\n\ntext | more\n", nil},
	} {
		t.Run(name, func(t *testing.T) {
			var got []int
			for _, b := range check(page.Page{Lines: strings.Split(c.in, "\n")}, 4) {
				got = append(got, b.line)
			}
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("bad rows = %v, want %v", got, c.want)
			}
		})
	}
}

func TestRun(t *testing.T) {
	dir := t.TempDir()
	broken := "| a | b |\n|---|---|\n| 1 |\n"
	for name, body := range map[string]string{"bad.md": broken, "old.md": page.Old + ".\n\n" + broken} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	var out strings.Builder
	n, err := run(&out, dir, []string{"."}, maxWords)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 || !strings.HasPrefix(out.String(), "bad.md:3: 1 cells, the table has 2") {
		t.Errorf("n=%d output=%q", n, out.String())
	}
	if _, err := run(&out, dir, nil, maxWords); err == nil {
		t.Error("no paths: want an error")
	}
}
