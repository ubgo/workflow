package gates

import (
	"bytes"
	"go/ast"
	"go/scanner"
	"go/token"
	"os"
	"strings"
	"testing"
	"unicode/utf8"
)

// maxLine is the longest line of a file that is no test, in characters. The
// text of a string counts as nothing: a message stays in one piece, so that it
// can be searched for.
const maxLine = 160

func TestLinesAreNotPacked(t *testing.T) {
	source(t, func(name string, _ *token.FileSet, _ *ast.File) {
		if strings.HasSuffix(name, "_test.go") {
			return
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		for i, l := range strings.Split(string(withoutText(src)), "\n") {
			if n := utf8.RuneCountInString(l); n > maxLine {
				t.Errorf("%s:%d is %d characters wide, the limit is %d: one field or one argument per line", name, i+1, n, maxLine)
			}
		}
	})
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
