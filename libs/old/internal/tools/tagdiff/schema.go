package main

import (
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// schemaDir is where a package that owns tables keeps them as SQL, a file per
// database, written by a test of the package from its declarations. The first
// line of a file has the generation: "-- ..., generation 3".
const schemaDir = "testdata/schema"

// makesTables finds a Go file whose package creates tables: it declares them
// for a migration, or starts a string with CREATE TABLE.
var makesTables = regexp.MustCompile("migrate\\.Contribution\\{|[`\"]CREATE TABLE")

var generationLine = regexp.MustCompile(`^--.*\bgeneration (\d+)`)

// schemasWritten fails for a package of a released module that creates tables
// and has no file in schemaDir: a change of its tables would go unseen.
func (r *repo) schemasWritten() error {
	files, err := r.git("ls-files", "--cached", "--others", "--exclude-standard")
	if err != nil {
		return err
	}
	owns := map[string]bool{}
	for _, f := range files {
		if d, ok := strings.CutSuffix(path.Dir(f), "/"+schemaDir); ok {
			owns[d] = true
		}
	}
	mods := moduleDirs(files)
	var missing []error
	seen := map[string]bool{}
	for _, f := range files {
		dir := path.Dir(f)
		if _, tagged := r.last[owner(mods, f)]; !tagged || seen[dir] || owns[dir] ||
			path.Ext(f) != ".go" || strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, err := os.ReadFile(filepath.Join(r.dir, f))
		if errors.Is(err, os.ErrNotExist) {
			continue // deleted, not yet committed
		}
		if err != nil {
			return err
		}
		if makesTables.Match(b) {
			seen[dir] = true
			missing = append(missing, fmt.Errorf("%s creates tables, but %s/%s has no file with them: add a test that writes it, as sqlstore has", f, dir, schemaDir))
		}
	}
	return errors.Join(missing...)
}

// moduleDirs is the directory of every go.mod among files; "" is the root.
func moduleDirs(files []string) []string {
	var out []string
	for _, f := range files {
		if path.Base(f) == "go.mod" {
			out = append(out, strings.TrimSuffix(strings.TrimSuffix(f, "go.mod"), "/"))
		}
	}
	return out
}

// owner is the directory of the module file f belongs to: the longest one
// above it. A file above every module belongs to none, "?".
func owner(mods []string, f string) string {
	best := "?"
	for _, d := range mods {
		if (d == "" || strings.HasPrefix(f, d+"/")) && (best == "?" || len(d) > len(best)) {
			best = d
		}
	}
	return best
}

// schemaBreaks compares the files in schemaDir of m's packages with those of
// its last tag. Every change counts, an added table too: old workers and the
// deploy have to know.
func schemaBreaks(r *repo, m module) ([]string, error) {
	then, err := r.git("ls-tree", "-r", "--name-only", m.tag())
	if err != nil {
		return nil, err
	}
	now, err := r.git("ls-files", "--cached", "--others", "--exclude-standard")
	if err != nil {
		return nil, err
	}
	tree, err := r.tree(m)
	if err != nil {
		return nil, err
	}
	old, err := schemas(tree, then, m)
	if err != nil {
		return nil, err
	}
	cur, err := schemas(r.dir, now, m)
	if err != nil {
		return nil, err
	}
	var broke []string
	var same []error
	for f, text := range cur {
		was, had := old[f]
		switch {
		case !had:
			broke = append(broke, f+": new")
		case was != text:
			broke = append(broke, f+": changed")
			if g, w := generation(text), generation(was); g <= w {
				same = append(same, fmt.Errorf("%s changed and has generation %d, the tag has %d: raise it, whatever the changelog says", f, g, w))
			}
		}
	}
	for f := range old {
		if _, ok := cur[f]; !ok {
			broke = append(broke, f+": gone")
		}
	}
	slices.Sort(broke)
	return broke, errors.Join(same...)
}

// schemas reads the schema files of m among files, which are relative to root.
func schemas(root string, files []string, m module) (map[string]string, error) {
	out := map[string]string{}
	mods := moduleDirs(files)
	for _, f := range files {
		if !strings.HasSuffix(path.Dir(f), "/"+schemaDir) || owner(mods, f) != m.dir {
			continue
		}
		b, err := os.ReadFile(filepath.Join(root, f))
		if errors.Is(err, os.ErrNotExist) {
			continue // deleted, not yet committed
		}
		if err != nil {
			return nil, err
		}
		out[f] = string(b)
	}
	return out, nil
}

// generation is the number in the first line of a schema file; 0 without one.
func generation(text string) int {
	m := generationLine.FindStringSubmatch(text)
	if m == nil {
		return 0
	}
	n, err := strconv.Atoi(m[1])
	if err != nil {
		return 0 // more digits than a generation will have
	}
	return n
}
