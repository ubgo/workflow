// Package page is what the checks of a Markdown page share: finding the
// pages, passing over fenced code, and knowing a page that still tells of the
// version before.
package page

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// Old is the sentence that marks a page not yet written for this version.
// Such a page is left out of the checks of style, and each check says so.
// The page leaves the exception by itself when the sentence goes, which it
// does with the rewrite.
const Old = "This page still describes v0.2"

// Page is one Markdown file.
type Page struct {
	Path  string // slashes, relative to the root given to Load
	Lines []string
}

// IsOld reports whether the page says of itself that it describes v0.2.
func (p Page) IsOld() bool {
	return slices.ContainsFunc(p.Lines, func(l string) bool { return strings.Contains(l, Old) })
}

// Load reads every .md file under paths, which are files or directories
// relative to root. No page at all is an error: a check over nothing must not
// pass.
func Load(root string, paths []string) ([]Page, error) {
	var out []Page
	for _, p := range paths {
		err := filepath.WalkDir(filepath.Join(root, p), func(f string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || filepath.Ext(f) != ".md" {
				return err
			}
			b, err := os.ReadFile(f)
			if err != nil {
				return err
			}
			rel, err := filepath.Rel(root, f)
			if err != nil {
				return err
			}
			out = append(out, Page{Path: filepath.ToSlash(rel), Lines: strings.Split(string(b), "\n")})
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	if len(out) == 0 {
		return nil, errors.New("no Markdown page given")
	}
	return out, nil
}

// Split parts the pages to check from the old ones, and says on stderr which
// were left out.
func Split(check string, pages []Page) []Page {
	var now []Page
	for _, p := range pages {
		if p.IsOld() {
			fmt.Fprintf(os.Stderr, "%s: %s left out: it says it still describes v0.2\n", check, p.Path)
			continue
		}
		now = append(now, p)
	}
	return now
}

// Prose calls line with the number and the text of every line outside fenced
// code.
func (p Page) Prose(line func(n int, text string)) {
	fence := ""
	for i, l := range p.Lines {
		t := strings.TrimSpace(l)
		if fence != "" {
			if strings.HasPrefix(t, fence) {
				fence = ""
			}
			continue
		}
		if strings.HasPrefix(t, "```") || strings.HasPrefix(t, "~~~") {
			fence = t[:3]
			continue
		}
		line(i+1, l)
	}
}
