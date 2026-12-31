package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	log := write("CHANGELOG.md", "## [Unreleased]\n\n## [store 0.3.2] - x\n\n## [0.3.1, store 0.3.1] - x\n")
	for name, c := range map[string]struct {
		in   string
		want string // what the output has, "" for none
	}{
		"right":              {"`v0.3.1` and `store/v0.3.2`\n\n```sh\ngo get github.com/ubgo/workflow@v0.3.1\ngo get github.com/ubgo/workflow/store@v0.3.2\n```\n", ""},
		"old root":           {"Install `v0.3.0`.", ":1: `v0.3.0`: the newest in the changelog is v0.3.1"},
		"ahead":              {"Install `v0.4.0`.", "the newest in the changelog is v0.3.1"},
		"old module":         {"x\n`store/v0.3.1`", ":2: `store/v0.3.1`: the newest in the changelog is v0.3.2"},
		"old module path":    {"go get github.com/ubgo/workflow/store@v0.3.1", "the newest in the changelog is v0.3.2"},
		"unknown module":     {"`shop/v0.3.1`", "no heading of the changelog names this module"},
		"another project":    {"`v0.3.1`, `example.com/lib v1.4.0`, go1.25.0, v9.9.9 in plain words", ""},
		"a line of versions": {"`v0.3.1`, `v0.3` and `v0.2.x`", ""},
		"two numbers":        {"go get github.com/ubgo/workflow@v0.3\ngo install github.com/ubgo/workflow/store/cmd/shop@v0.3", ""},
		"two old numbers":    {"go get github.com/ubgo/workflow@v0.2", ":1: github.com/ubgo/workflow@v0.2: the newest in the changelog is v0.3.1"},
		"an old command":     {"go install github.com/ubgo/workflow/store/cmd/shop@v0.2.9", "the newest in the changelog is v0.3.2"},
	} {
		t.Run(name, func(t *testing.T) {
			f := write("README.md", c.in)
			var out strings.Builder
			n, err := run(&out, log, []string{f})
			if err != nil {
				t.Fatal(err)
			}
			if (n > 0) != (c.want != "") || !strings.Contains(out.String(), c.want) {
				t.Errorf("n=%d output=%q, want %q", n, out.String(), c.want)
			}
		})
	}
	if _, err := run(&strings.Builder{}, log, []string{write("none.md", "Take the newest.")}); err == nil {
		t.Error("a file that names no version: want an error")
	}
	if _, err := run(&strings.Builder{}, log, nil); err == nil {
		t.Error("no files: want an error")
	}
}
