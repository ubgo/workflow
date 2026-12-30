// Command mdcells reports Markdown tables that do not render or cannot be
// read: a row with another number of cells than its header, and a cell with
// more words than a table can carry.
//
// Why it exists: a "|" inside a cell splits it, also inside a code span, and
// GitHub then drops what is left over without a word. And a cell that grew
// into a paragraph is a column a few letters wide on a phone. Neither shows in
// the source.
//
// Usage: go run ./examples/internal/doccheck/mdcells [-max N] FILE_OR_DIR...
// It exits 1 and prints file:line for every bad row. A page that says it
// still describes v0.2 is left out.
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"

	"github.com/ubgo/workflow/examples/internal/doccheck/page"
)

// maxWords is the most words a cell may have. The longest cell of the guides
// had 30 when the check was written.
const maxWords = 40

func main() {
	limit := flag.Int("max", maxWords, "the most words a cell may have")
	flag.Parse()
	n, err := run(os.Stdout, ".", flag.Args(), *limit)
	if err != nil {
		fmt.Fprintln(os.Stderr, "mdcells:", err)
		os.Exit(1)
	}
	if n > 0 {
		fmt.Fprintf(os.Stderr, "mdcells: %d bad row(s); write \\| for a bar inside a cell, and move long text below the table\n", n)
		os.Exit(1)
	}
}

// run checks the tables of every page under paths and returns how many
// problems it printed.
func run(w io.Writer, root string, paths []string, limit int) (int, error) {
	pages, err := page.Load(root, paths)
	if err != nil {
		return 0, err
	}
	total := 0
	for _, p := range page.Split("mdcells", pages) {
		for _, b := range check(p, limit) {
			if _, err := fmt.Fprintf(w, "%s:%d: %s\n", p.Path, b.line, b.why); err != nil {
				return total, err
			}
			total++
		}
	}
	return total, nil
}

type bad struct {
	line int
	why  string
}

// delimiter is the row under a table's header.
var delimiter = regexp.MustCompile(`^\s*\|?\s*:?-+:?\s*(\|\s*:?-+:?\s*)*\|?\s*$`)

// check returns the bad rows of p. A table is a line with a bar above a
// delimiter row, and ends at the first line without a bar.
func check(p page.Page, limit int) []bad {
	var out []bad
	width, prev, prevLine := 0, "", 0 // width is 0 outside a table
	words := func(n int, row []string) {
		for i, c := range row {
			if got := len(strings.Fields(plain(c))); got > limit {
				out = append(out, bad{n, fmt.Sprintf("cell %d has %d words, the most is %d", i+1, got, limit)})
			}
		}
	}
	p.Prose(func(n int, text string) {
		defer func() { prev, prevLine = text, n }()
		if !strings.Contains(text, "|") {
			width = 0
			return
		}
		row := cells(text)
		switch {
		case width == 0 && delimiter.MatchString(text) && prevLine == n-1 && strings.Contains(prev, "|"):
			head := cells(prev)
			width = len(row)
			if len(head) != width {
				out = append(out, bad{n, fmt.Sprintf("the header has %d cells and the row under it %d, so this is no table", len(head), width)})
			}
			words(prevLine, head)
		case width != 0:
			if len(row) != width {
				out = append(out, bad{n, fmt.Sprintf("%d cells, the table has %d", len(row), width)})
			}
			words(n, row)
		}
	})
	return out
}

// cells splits a row at each bar not written "\|".
func cells(row string) []string {
	row = strings.TrimPrefix(strings.TrimSpace(row), "|")
	var out []string
	start := 0
	for i := range len(row) {
		if row[i] == '|' && (i == 0 || row[i-1] != '\\') {
			out = append(out, row[start:i])
			start = i + 1
		}
	}
	if strings.TrimSpace(row[start:]) != "" {
		out = append(out, row[start:])
	}
	return out
}

// target is the part of a link a reader does not see.
var target = regexp.MustCompile(`\]\([^)]*\)`)

func plain(cell string) string { return target.ReplaceAllString(cell, "]") }
