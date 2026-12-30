package page

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestLoadAndSplit(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "docs", "deep"), 0o755); err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{
		"README.md":      "> " + Old + ", sorry.\n",
		"docs/a.md":      "New.\n",
		"docs/deep/b.md": "New too.\n",
		"docs/code.go":   "package x\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	pages, err := Load(dir, []string{"README.md", "docs"})
	if err != nil {
		t.Fatal(err)
	}
	if len(pages) != 3 {
		t.Errorf("pages = %d, want 3", len(pages))
	}
	var got []string
	for _, p := range Split("test", pages) {
		got = append(got, p.Path)
	}
	if want := []string{"docs/a.md", "docs/deep/b.md"}; !reflect.DeepEqual(got, want) {
		t.Errorf("checked = %v, want %v", got, want)
	}
	for _, bad := range [][]string{nil, {"docs/code.go"}, {"missing"}} {
		if _, err := Load(dir, bad); err == nil {
			t.Errorf("Load(%v): want an error", bad)
		}
	}
}

func TestProse(t *testing.T) {
	in := "one\n```go\ncode\n~~~\n```\ntwo\n~~~\ncode\n```\n~~~\nthree"
	var got []int
	Page{Lines: strings.Split(in, "\n")}.Prose(func(n int, _ string) { got = append(got, n) })
	if want := []int{1, 6, 11}; !reflect.DeepEqual(got, want) {
		t.Errorf("prose lines = %v, want %v", got, want)
	}
}
