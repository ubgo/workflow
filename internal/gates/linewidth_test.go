package gates

import (
	"bytes"
	"go/ast"
	"go/scanner"
	"go/token"
	"os"
	"path"
	"strings"
	"testing"
	"unicode/utf8"
)

// maxLine is the longest line of a file that is no test, in characters. The
// text of a string counts as nothing: a message stays in one piece, so that it
// can be searched for.
const maxLine = 160

// wideLines is how many longer lines a directory still has. A number only goes
// down, and a directory that has none leaves the list.
var wideLines = map[string]int{
	"admin":                 2,
	"bench":                 5,
	"engine":                5,
	"engine/backendtest":    12,
	"examples/guard":        1,
	"examples/reference":    2,
	"examples/run-states":   1,
	"examples/waiting":      1,
	"journal":               15,
	"lib/guard":             1,
	"memory":                5,
	"otel":                  3,
	"recorder":              2,
	"recorder/recordertest": 1,
	"sqlstore":              5,
	"sqlstore/outbox":       1,
	"undo":                  2,
	"workflowvet":           3,
}

func TestLinesAreNotPacked(t *testing.T) {
	wide := map[string]int{}
	source(t, func(name string, _ *token.FileSet, _ *ast.File) {
		if strings.HasSuffix(name, "_test.go") {
			return
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		dir := path.Dir(name)
		for i, l := range strings.Split(string(withoutText(src)), "\n") {
			n := utf8.RuneCountInString(l)
			if n <= maxLine {
				continue
			}
			wide[dir]++
			if wideLines[dir] == 0 {
				t.Errorf("%s:%d is %d characters wide, the limit is %d: one field or one argument per line", name, i+1, n, maxLine)
			}
		}
	})
	for dir, n := range wideLines {
		if wide[dir] != n {
			t.Errorf("%s has %d lines over %d characters, wideLines says %d: it goes down with each one split, and never up", dir, wide[dir], maxLine, n)
		}
	}
}

// withoutText is src with the text of each string taken out, its lines kept.
func withoutText(src []byte) []byte {
	fset := token.NewFileSet()
	file := fset.AddFile("", fset.Base(), len(src))
	var s scanner.Scanner
	s.Init(file, src, nil, 0)
	var out bytes.Buffer
	last := 0
	for {
		pos, tok, lit := s.Scan()
		if tok == token.EOF {
			break
		}
		if tok != token.STRING {
			continue
		}
		from := file.Offset(pos)
		out.Write(src[last:from])
		out.WriteString(`""` + strings.Repeat("\n", strings.Count(lit, "\n")))
		last = from + len(lit)
	}
	out.Write(src[last:])
	return out.Bytes()
}

func TestWithoutText(t *testing.T) {
	for src, want := range map[string]string{
		"a := \"long // text\" // why\n": "a := \"\" // why\n",
		"a := `one\ntwo` + b\n":          "a := \"\"\n + b\n",
		"f('\"', \"x\")\n":               "f('\"', \"\")\n",
	} {
		if got := string(withoutText([]byte(src))); got != want {
			t.Errorf("%q gives %q, want %q", src, got, want)
		}
	}
}
