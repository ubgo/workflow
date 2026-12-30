// Command pagewords reports a page that grew past twice the length it was
// planned with.
//
// Why it exists: guides grow a paragraph at a time, each one useful, until
// nobody reads the page. A page over its limit is cut or becomes two.
//
// Words are those a reader reads as text: fenced code is left out, since it is
// copied from a tested program.
//
// Usage: go run ./examples/internal/doccheck/pagewords FILE_OR_DIR...
// It exits 1 and prints every page over its limit. A page that says it still
// describes v0.2 is left out.
package main

import (
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/ubgo/workflow/examples/internal/doccheck/page"
)

// slack is how many times its planned length a page may have.
const slack = 2

// plannedDefault is the planned length of a page with no line in planned: one
// concept or one layer.
const plannedDefault = 2000

// planned is the planned length of a page in words, by path; a key that ends
// in "/" covers the pages below it, and the longest key wins. 0 is no limit.
var planned = map[string]int{
	"README.md":                           1500,
	"docs/start/quickstart.md":            1200,
	"docs/start/":                         1500,
	"docs/start/first-flow.md":            2000,
	"docs/concepts/recovery.md":           1500,
	"docs/concepts/errors-and-retries.md": 1500,
	"docs/guides/payment-provider.md":     1000,
	"docs/libraries/":                     1500,
	"docs/reference/":                     0, // looked up, not read
	"examples/":                           250,
}

// toCut are pages known to be over their limit, with the words they may not
// pass until they are cut. Nothing is added here to make a page pass.
var toCut = map[string]int{
	"docs/guides/payment-provider.md": 3000,
}

func main() {
	n, err := run(os.Stdout, ".", os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "pagewords:", err)
		os.Exit(1)
	}
	if n > 0 {
		fmt.Fprintf(os.Stderr, "pagewords: %d page(s) too long; cut the page or make it two\n", n)
		os.Exit(1)
	}
}

// run counts the words of every page under paths and returns how many pages
// are over their limit.
func run(w io.Writer, root string, paths []string) (int, error) {
	pages, err := page.Load(root, paths)
	if err != nil {
		return 0, err
	}
	total := 0
	for _, p := range page.Split("pagewords", pages) {
		most := limit(p.Path)
		if got := count(p); most > 0 && got > most {
			if _, err := fmt.Fprintf(w, "%s: %d words, the most is %d\n", p.Path, got, most); err != nil {
				return total, err
			}
			total++
		}
	}
	return total, nil
}

// limit is the most words the page at path may have; 0 is no limit.
func limit(path string) int {
	if n, ok := toCut[path]; ok {
		return n
	}
	best, words := "", plannedDefault
	for k, n := range planned {
		if len(k) > len(best) && (k == path || strings.HasSuffix(k, "/") && strings.HasPrefix(path, k)) {
			best, words = k, n
		}
	}
	return slack * words
}

// count is the number of words of p outside fenced code and HTML comments of
// one line (the marks of the snippets).
func count(p page.Page) int {
	n := 0
	p.Prose(func(_ int, text string) {
		if !strings.HasPrefix(strings.TrimSpace(text), "<!--") {
			n += len(strings.Fields(text))
		}
	})
	return n
}
