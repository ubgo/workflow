package main

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/ubgo/workflow/examples/internal/semver"
)

// module is a released module: its directory in the repository ("" is the
// root), which is also the prefix of its tags, and its last tag.
type module struct {
	dir  string
	last semver.Version
}

func (m module) String() string { return cmp.Or(m.dir, "the root module") }

// name is what an upgrade note calls the module.
func (m module) name() string { return cmp.Or(m.dir, "workflow") }

func (m module) tag() string { return path.Join(m.dir, m.last.String()) }

// repo is the repository under test.
type repo struct {
	dir       string
	last      map[string]semver.Version // by module directory, over the tags in HEAD's history
	unreached []string                  // newer tags, from first on, outside that history
	tmp       string
	trees     map[string]string // by commit: where its files are
	differ    string            // the apidiff program, once installed
}

// open reads the tags. A shallow clone without tags is an error: it would
// find nothing to compare with, and pass.
func open(dir string) (*repo, error) {
	r := &repo{dir: dir, last: map[string]semver.Version{}, trees: map[string]string{}}
	merged, err := r.git("tag", "--merged", "HEAD")
	if err != nil {
		return nil, err
	}
	for _, t := range merged {
		if m, v, ok := parseTag(t); ok && v.Compare(r.last[m]) >= 0 {
			r.last[m] = v
		}
	}
	all, err := r.git("tag")
	if err != nil {
		return nil, err
	}
	for _, t := range all {
		if m, v, ok := parseTag(t); ok && v.Compare(first) >= 0 && v.Compare(r.last[m]) > 0 {
			r.unreached = append(r.unreached, t)
		}
	}
	shallow, err := r.git("rev-parse", "--is-shallow-repository")
	if err != nil {
		return nil, err
	}
	if len(merged) == 0 && slices.Equal(shallow, []string{"true"}) {
		return nil, errors.New("this clone is shallow and has no tags to compare with; get them with \"git fetch --unshallow --tags\"")
	}
	r.tmp, err = os.MkdirTemp("", "tagdiff")
	return r, err
}

// parseTag reads "v0.3.1" or "sqlstore/v0.3.1".
func parseTag(t string) (dir string, v semver.Version, ok bool) {
	dir, name := path.Split(t)
	v, ok = semver.Parse(name)
	return strings.TrimSuffix(dir, "/"), v, ok
}

func (r *repo) close() { _ = os.RemoveAll(r.tmp) } // a leftover in the temporary directory harms nothing

// released is every module with a tag to compare with, by directory.
func (r *repo) released() []module {
	var out []module
	for d, v := range r.last {
		if v.Compare(first) >= 0 {
			out = append(out, module{d, v})
		}
	}
	slices.SortFunc(out, func(a, b module) int { return cmp.Compare(a.dir, b.dir) })
	return out
}

// unmerged is the newest tags of the modules that were released from first on,
// but of which this history has no such release.
func (r *repo) unmerged() []string {
	newest := map[string]module{}
	for _, t := range r.unreached {
		if d, v, _ := parseTag(t); r.last[d].Compare(first) < 0 && v.Compare(newest[d].last) > 0 {
			newest[d] = module{d, v}
		}
	}
	var out []string
	for _, m := range newest {
		out = append(out, m.tag())
	}
	slices.Sort(out)
	return out
}

// git runs git in the repository and returns the lines it printed.
func (r *repo) git(args ...string) ([]string, error) {
	out, err := command(r.dir, "git", args...)
	if err != nil {
		return nil, err
	}
	return strings.FieldsFunc(out, func(c rune) bool { return c == '\n' }), nil
}

// command runs a program in dir and returns what it printed; its error has
// what it printed to stderr.
func command(dir, name string, args ...string) (string, error) {
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	var out, errs bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errs
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("%s %s: %w\n%s", name, strings.Join(args, " "), err, strings.TrimSpace(errs.String()))
	}
	return out.String(), nil
}

// tree is a directory with every file of the commit m was last tagged at.
// The whole repository, so go.work gives the module its siblings of then.
func (r *repo) tree(m module) (string, error) {
	commit, err := r.git("rev-parse", m.tag()+"^{commit}")
	if err != nil {
		return "", err
	}
	if d, ok := r.trees[commit[0]]; ok {
		return d, nil
	}
	d := filepath.Join(r.tmp, commit[0])
	if err := os.Mkdir(d, 0o755); err != nil {
		return "", err
	}
	tar := d + ".tar"
	if _, err := r.git("archive", "--format=tar", "-o", tar, commit[0]); err != nil {
		return "", err
	}
	if _, err := command(d, "tar", "-xf", tar); err != nil {
		return "", err
	}
	r.trees[commit[0]] = d
	return d, os.Remove(tar)
}
