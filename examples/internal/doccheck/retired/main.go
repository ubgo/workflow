// Command retired reports text that still tells of v0.2, or of a rule the
// library dropped: a name of its API that is gone, or a phrase that states a
// rule that no longer holds.
//
// Why it exists: a page moved over from the version before reads well and is
// wrong. Code that uses an old name does not compile; prose and comments do.
//
// The names are in names.txt and the phrases in phrases.txt, beside this file.
// In a Go file only the comments are read. A sentence that says "v0.2" is
// about that version and is passed over, and so is a page that says it still
// describes v0.2. The guide for moving, the changelog and legacy/ are left
// out by the task that names the files.
//
// Usage: go run ./examples/internal/doccheck/retired FILE...
// It exits 1 and prints file:line: name for every hit.
package main

import (
	_ "embed"
	"errors"
	"fmt"
	"go/scanner"
	"go/token"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/ubgo/workflow/examples/internal/doccheck/page"
)

//go:embed names.txt
var namesFile string

//go:embed phrases.txt
var phrasesFile string

// old is the version whose mention makes a sentence history.
const old = "v0.2"

func main() {
	l, err := parse(namesFile, phrasesFile)
	n := 0
	if err == nil {
		n, err = l.run(os.Stdout, os.Args[1:])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "retired:", err)
		os.Exit(1)
	}
	if n > 0 {
		fmt.Fprintf(os.Stderr, "retired: %d hit(s); write what v0.3 does, or say \"v0.2\" in the sentence when it is about that version\n", n)
		os.Exit(1)
	}
}

type list struct {
	names   map[string]bool
	phrases []phrase
}

type phrase struct{ text, now string }

// parse reads the two lists. An empty one is an error: a check for nothing
// must not pass.
func parse(names, phrases string) (list, error) {
	l := list{names: map[string]bool{}}
	for _, n := range entries(names) {
		l.names[n] = true
	}
	for _, e := range entries(phrases) {
		text, now, ok := strings.Cut(e, " => ")
		if !ok || text == "" || now == "" {
			return l, fmt.Errorf("phrases.txt: %q has no \" => \" with what is true now", e)
		}
		l.phrases = append(l.phrases, phrase{normal(text), now})
	}
	if len(l.names) == 0 || len(l.phrases) == 0 {
		return l, errors.New("a list is empty")
	}
	return l, nil
}

func entries(file string) []string {
	var out []string
	for line := range strings.SplitSeq(file, "\n") {
		if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "#") {
			out = append(out, line)
		}
	}
	return out
}

// normal is a text as phrases are compared: lower case, without backticks.
func normal(s string) string { return strings.ToLower(strings.ReplaceAll(s, "`", "")) }

// line is a line of text a reader reads, at its place in the file.
type line struct {
	n    int
	text string
}

// run checks the files and returns how many hits it printed.
func (l list) run(w io.Writer, files []string) (int, error) {
	if len(files) == 0 {
		return 0, errors.New("no files given")
	}
	total := 0
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			return total, err
		}
		var text []line
		if filepath.Ext(f) == ".go" {
			text = comments(b)
		} else {
			p := page.Page{Path: f, Lines: strings.Split(string(b), "\n")}
			for _, p := range page.Split("retired", []page.Page{p}) {
				for i, t := range p.Lines {
					text = append(text, line{i + 1, t})
				}
			}
		}
		for _, t := range text {
			for _, hit := range l.hits(t.text) {
				if _, err := fmt.Fprintf(w, "%s:%d: %s\n", f, t.n, hit); err != nil {
					return total, err
				}
				total++
			}
		}
	}
	return total, nil
}

// word is an identifier, with the package before it if there is one.
var word = regexp.MustCompile(`(?:([a-z]\w*)\.)?([A-Z]\w*)`)

// hits returns what is retired in one line, each name once.
func (l list) hits(text string) []string {
	var out []string
	add := func(s string) {
		if !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	for _, text := range sentences(text) {
		if strings.Contains(text, old) {
			continue
		}
		for _, m := range word.FindAllStringSubmatchIndex(text, -1) {
			name := text[m[4]:m[5]]
			if m[4] > 0 && isWord(text[m[4]-1]) {
				continue // the end of a longer word: Cap in doCap
			}
			if l.names[name] {
				add(name)
			} else if m[2] >= 0 && l.names[text[m[2]:m[5]]] {
				add(text[m[2]:m[5]])
			}
		}
		low := normal(text)
		for _, p := range l.phrases {
			if strings.Contains(low, p.text) {
				add(fmt.Sprintf("%q: %s", p.text, p.now))
			}
		}
	}
	return out
}

// sentences cuts a line where a sentence ends: a paragraph is one line, and
// one mention of v0.2 must not excuse all of it. A cell of a table goes with
// its row, which is one statement.
func sentences(text string) []string {
	if strings.HasPrefix(strings.TrimSpace(text), "|") {
		return []string{text}
	}
	return ends.Split(text, -1)
}

var ends = regexp.MustCompile(`[.!?][*_)"]*\s+`)

func isWord(b byte) bool {
	return b == '_' || b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z'
}

// comments returns the lines of the comments of a Go file.
func comments(src []byte) []line {
	var out []line
	fset := token.NewFileSet()
	file := fset.AddFile("", -1, len(src))
	var s scanner.Scanner
	s.Init(file, src, func(token.Position, string) {}, scanner.ScanComments)
	for {
		pos, tok, lit := s.Scan()
		if tok == token.EOF {
			return out
		}
		if tok != token.COMMENT {
			continue
		}
		for i, t := range strings.Split(lit, "\n") {
			out = append(out, line{file.Line(pos) + i, t})
		}
	}
}
