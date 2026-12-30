// Command tagdiff compares this tree with the last tag of each module and
// fails when the next tag would be a patch that takes something away.
//
// Why it exists: a patch release once renamed every table of the store, and
// an app that ran "go get -u" found out in production. The rule since then:
// before v1, a removed or changed exported name and a change of the tables
// each need a new minor version, and a note that says what to do.
//
//	tagdiff api     // the exported API of every package outside internal/
//	tagdiff schema  // the tables, as the files under testdata/schema write them
//
// A change that breaks passes when the changelog is ready for it: above the
// section of the module's last tag, one under [Unreleased] or one that names
// the module has a heading "### Upgrade" whose text names the module in a code
// span (`sqlstore`; the root module is `workflow`), and the version it gives
// the module, if it gives one yet, is a new minor version. So work in progress
// needs the note, and the release needs the note and the number. A note for
// another module does not count, and a changelog that has no section for the
// last tag is an error: nobody could say which notes are new.
//
// A branch that lacks the commit of a release tag while no older one is in its
// history has nothing to compare with, and fails too: merge main first.
//
// Only tags from v0.3.0 on count. v0.2 is another design in the same module
// path, and nothing is gained by listing that everything is gone. Until
// v0.3.0 is tagged, both commands say there is nothing to compare.
//
// Usage: go run ./examples/internal/tagdiff [-dir DIR] api|schema
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/ubgo/workflow/examples/internal/changelog"
	"github.com/ubgo/workflow/examples/internal/semver"
)

// first is the oldest release something is compared with.
var first = semver.Version{Minor: 3}

// changelogFile is where a release says what it is.
const changelogFile = "CHANGELOG.md"

func main() {
	dir := flag.String("dir", ".", "the repository's root")
	flag.Parse()
	n, err := run(os.Stdout, *dir, flag.Args())
	if err != nil {
		fmt.Fprintln(os.Stderr, "tagdiff:", err)
		os.Exit(1)
	}
	if n > 0 {
		fmt.Fprintf(os.Stderr, "tagdiff: %d module(s) changed in a way the changelog is not ready for\n", n)
		os.Exit(1)
	}
}

// comparison returns what broke in m since its last tag, a line each.
type comparison func(r *repo, m module) ([]string, error)

// run compares every module with its last tag and returns how many broke
// without the changelog saying so.
func run(w io.Writer, dir string, args []string) (int, error) {
	if len(args) != 1 {
		return 0, fmt.Errorf("say what to compare: api or schema")
	}
	r, err := open(dir)
	if err != nil {
		return 0, err
	}
	defer r.close()
	var compare comparison
	switch args[0] {
	case "api":
		compare = apiBreaks
	case "schema":
		if err := r.schemasWritten(); err != nil {
			return 0, err
		}
		compare = schemaBreaks
	default:
		return 0, fmt.Errorf("%q: say api or schema", args[0])
	}
	say := func(format string, a ...any) {
		if err == nil {
			_, err = fmt.Fprintf(w, args[0]+": "+format+"\n", a...)
		}
	}
	for _, t := range r.unreached {
		say("note: %s is not in the history of this branch, so nothing is compared with it", t)
	}
	mods := r.released()
	if lost := r.unmerged(); len(lost) > 0 {
		return 0, fmt.Errorf("%s: released, but no release of it is in the history of this branch; merge main, or nothing would be compared", strings.Join(lost, ", "))
	}
	if len(mods) == 0 {
		say("nothing to compare: no tag from %s on in the history of this branch", first)
		return 0, err
	}
	log, lerr := changelog.Read(filepath.Join(dir, changelogFile))
	if lerr != nil {
		return 0, lerr
	}
	failed := 0
	for _, m := range mods {
		broke, cerr := compare(r, m)
		if cerr != nil {
			return failed, fmt.Errorf("%s since %s: %w", m, m.tag(), cerr)
		}
		if len(broke) == 0 {
			say("%s: nothing taken away since %s", m, m.tag())
			continue
		}
		missing, rerr := ready(log, m)
		if rerr != nil {
			return failed, rerr
		}
		if missing == "" {
			say("%s: changed since %s, and the changelog says so:\n  %s", m, m.tag(), strings.Join(broke, "\n  "))
			continue
		}
		failed++
		say("%s: %s\n  %s", m, missing, strings.Join(broke, "\n  "))
	}
	return failed, err
}

// ready is what the changelog lacks for a release of m that breaks, or "".
func ready(log changelog.Log, m module) (string, error) {
	note, named, found := false, false, false
	var next semver.Version
	for _, s := range log {
		v, ok := s.Version(m.dir)
		if ok && v.Compare(m.last) <= 0 {
			found = v == m.last
			break
		}
		if ok && !named {
			next, named = v, true
		}
		note = note || (ok || s.Unreleased()) && strings.Contains(s.Upgrade, "`"+m.name()+"`")
	}
	switch {
	case !found:
		return "", fmt.Errorf("%s: no heading names %s, so nobody can say which notes came after it", changelogFile, m.tag())
	case named && !next.MayBreak(m.last):
		return fmt.Sprintf("the changelog calls the next release %s, but after %s this needs a new minor version", next, m.last), nil
	case !note:
		return fmt.Sprintf("this breaks users of %s: write \"### Upgrade\" in %s with what they must do, name `%s` in it, and tag a new minor version next", m.last, changelogFile, m.name()), nil
	}
	return "", nil
}
