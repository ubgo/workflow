// Command names fails when a page names something of the library that does not exist.
//
// Why it exists: the Go code of a page is copied from a program that compiles, but a name in
// a sentence is only text. An option that was renamed, or never had that name, stays on the
// page, and so does its link: pkg.go.dev opens the package for a name that it lacks.
//
// What it reads of every Markdown file given (directories are walked), outside fenced code:
//
//   - a link to pkg.go.dev of a package of ours: the package, and the name behind the #;
//   - a name with its package, in a code span or not: recorder.WithInputs, journal.View.Stands;
//   - in a code span, a type with its member, View.Stands, and a name alone, WithInputs: some
//     package has it, or the Go code on the page does, which is an app's own, or the file of
//     other names, such as those of Go itself.
//
// A page about an older version names what is gone: with -links only its links are read.
//
// Usage: go run ./internal/tools/doccheck/names [-others FILE] [-links PAGE,...] FILE_OR_DIR...
// It is run in the root of the repository, whose Go files it reads.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

func main() {
	others := flag.String("others", "", "a file with the names, one in a line, that are not of this repository")
	links := flag.String("links", "", "pages of which only the links are read, with a comma between two")
	flag.Parse()
	bad, err := run(os.Stdout, ".", *others, strings.Split(*links, ","), flag.Args())
	if err != nil {
		fmt.Fprintln(os.Stderr, "names:", err)
		os.Exit(1)
	}
	if bad > 0 {
		fmt.Fprintf(os.Stderr, "names: %d name(s) that do not exist\n", bad)
		os.Exit(1)
	}
}

// run reads the pages against the Go code below root and returns how many names are wrong.
func run(w io.Writer, root, othersFile string, onlyLinks, paths []string) (bad int, err error) {
	c := checker{code: code{}, others: map[string]bool{}, used: map[string]bool{}}
	if err := c.code.read(root); err != nil {
		return 0, err
	}
	if othersFile != "" {
		b, err := os.ReadFile(filepath.Join(root, othersFile))
		if err != nil {
			return 0, err
		}
		for line := range strings.Lines(string(b)) {
			if name, _, _ := strings.Cut(line, "#"); strings.TrimSpace(name) != "" {
				c.others[strings.TrimSpace(name)] = true
			}
		}
	}
	pages, err := markdown(root, paths)
	if err != nil {
		return 0, err
	}
	names := 0
	for _, p := range pages {
		b, err := os.ReadFile(filepath.Join(root, p))
		if err != nil {
			return bad, err
		}
		found, n := c.page(string(b), slices.Contains(onlyLinks, p))
		names += n
		for _, f := range found {
			bad++
			if _, err := fmt.Fprintf(w, "%s:%d: %s\n", p, f.line, f.says); err != nil {
				return bad, err
			}
		}
	}
	if names == 0 {
		return bad, errors.New("no name of this repository found: wrong pages, or wrong folder")
	}
	for _, o := range slices.Sorted(maps.Keys(c.others)) {
		if !c.used[o] {
			bad++
			if _, err := fmt.Fprintf(w, "%s: no page names %s: take it out\n", othersFile, o); err != nil {
				return bad, err
			}
		}
	}
	return bad, nil
}

// markdown are the Markdown files at the paths and below them.
func markdown(root string, paths []string) (files []string, err error) {
	for _, p := range paths {
		err := filepath.WalkDir(filepath.Join(root, p), func(name string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || filepath.Ext(name) != ".md" {
				return err
			}
			rel, err := filepath.Rel(root, name)
			files = append(files, filepath.ToSlash(rel))
			return err
		})
		if err != nil {
			return nil, err
		}
	}
	return files, nil
}

// checker holds what the code has, and the names of others.
type checker struct {
	code   code
	others map[string]bool
	used   map[string]bool // the others that some page names
}

type finding struct {
	line int
	says string
}

var (
	reference = regexp.MustCompile(`https://pkg\.go\.dev/` + module + `((?:/[\w.-]+)*)(?:@[\w.-]+)?(?:#([\w.-]+))?`)
	linkText  = regexp.MustCompile("\\[`([\\w.]+)`\\]\\(https://pkg\\.go\\.dev/" + module + `[^)#]*#([\w.-]+)\)`)
	places    = regexp.MustCompile(`^(?:example|pkg|hdr|section)-`) // parts of a page there that are no name
	target    = regexp.MustCompile(`\]\([^)]*\)|https?://\S+`)
	span      = regexp.MustCompile("`[^`]+`")
	fences    = regexp.MustCompile("(?ms)^[ \t]*(?:```|~~~)go\n.*?^[ \t]*(?:```|~~~)")
	word      = regexp.MustCompile(`\b[A-Z]\w*`)
	// a name with what stands before it, and not a part of a longer word, a path or a file
	dotted = regexp.MustCompile(`(^|[^\w./"#@-])([A-Za-z]\w*(?:\.[A-Z]\w*)+)($|[^\w/.-]|\.(?:\W|$))`)
	// one exported name alone: a code span that is a name, a call or a literal of it
	single = regexp.MustCompile("^`[*&]?([A-Z]\\w*[a-z]\\w*)(?:[({\\[].*)?`$")
)

// page is what is wrong on one page, and how many names of this repository it has.
func (c *checker) page(text string, onlyLinks bool) (found []finding, names int) {
	own := map[string]bool{}
	for _, block := range fences.FindAllString(text, -1) {
		for _, name := range word.FindAllString(block, -1) {
			own[name] = true
		}
	}
	fenced := false
	for i, line := range strings.Split(text, "\n") {
		if t := strings.TrimSpace(line); strings.HasPrefix(t, "```") || strings.HasPrefix(t, "~~~") {
			fenced = !fenced
			continue
		}
		if fenced {
			continue
		}
		wrong := func(format string, a ...any) { found = append(found, finding{i + 1, fmt.Sprintf(format, a...)}) }
		for _, m := range reference.FindAllStringSubmatch(line, -1) {
			names++
			dir, name := strings.TrimPrefix(m[1], "/"), m[2]
			switch p := c.code[dir]; {
			case p == nil:
				wrong("a link to package %s, which does not exist", module+m[1])
			case name != "" && !places.MatchString(name) && !c.code.has(p, strings.Split(name, ".")):
				wrong("a link to %s of package %s, which has no such name", name, p.name)
			}
		}
		for _, m := range linkText.FindAllStringSubmatch(line, -1) {
			if !places.MatchString(m[2]) && !slices.Contains(strings.Split(m[1], "."), m[2][strings.LastIndex(m[2], ".")+1:]) {
				wrong("the link of %s goes to %s", m[1], m[2])
			}
		}
		if onlyLinks {
			continue
		}
		line = target.ReplaceAllString(line, "]")
		for rest := line; ; {
			m := dotted.FindStringSubmatchIndex(rest)
			if m == nil {
				break
			}
			if name := rest[m[4]:m[5]]; c.known(name) {
				names++
			} else if c.judged(name) && !own[name[:strings.Index(name, ".")]] {
				wrong("%s does not exist", name)
			}
			rest = rest[m[5]:]
		}
		for _, s := range span.FindAllString(line, -1) {
			m := single.FindStringSubmatch(s)
			if m == nil {
				continue
			}
			if c.known(m[1]) {
				names++
			} else if !own[m[1]] {
				wrong("%s is no name of any package", m[1])
			}
		}
	}
	return found, names
}

// known reports whether a package has the name, or the file of other names does.
func (c *checker) known(name string) bool {
	if c.others[name] {
		c.used[name] = true
		return true
	}
	parts := strings.Split(name, ".")
	for _, p := range c.code {
		if p.name == parts[0] && c.code.has(p, parts[1:]) || c.code.has(p, parts) || len(parts) == 1 && p.members[name] {
			return true
		}
	}
	return false
}

// judged reports whether a dotted name is for us to know: it begins with a package of ours
// or with an exported name. Others are variables and packages of somebody else.
func (c *checker) judged(name string) bool {
	first, _, _ := strings.Cut(name, ".")
	if first[0] >= 'A' && first[0] <= 'Z' {
		return true
	}
	for _, p := range c.code {
		if p.name == first {
			return true
		}
	}
	return false
}
