// Package changelog reads the headings of CHANGELOG.md: which release of
// which module each section describes, and whether it tells a user what to do
// to upgrade. Two checks need it, so the reading is here once: the version
// the README names (doccheck/readmeversion) and the compare with the last tag
// (tagdiff).
package changelog

import (
	"fmt"
	"os"
	"regexp"
	"strings"

	"github.com/ubgo/workflow/examples/internal/semver"
)

// Root is the name of the root module, which a heading gives as a version
// alone.
const Root = ""

// EveryModule is the entry of a heading whose version is that of every
// module: "## [0.3.0, every module] - 2027-01-15".
const EveryModule = "every module"

// Section is one "## [...]" part of the changelog.
type Section struct {
	Heading string
	// Releases is the version of each module the heading names; empty for
	// [Unreleased].
	Releases map[string]semver.Version
	// All is set when the heading says "every module".
	All bool
	// Upgrade is the text below the headings that start with "Upgrad": what a
	// user must do. "" when the section has none, or nothing stands there.
	Upgrade string
}

// Unreleased says that the section is for what has no version yet.
func (s Section) Unreleased() bool { return s.Heading == unreleased }

const unreleased = "Unreleased"

// Version is the version the section gives module, if it names it.
func (s Section) Version(module string) (semver.Version, bool) {
	if v, ok := s.Releases[module]; ok {
		return v, true
	}
	if s.All {
		return s.Releases[Root], true
	}
	return semver.Version{}, false
}

// Log is the changelog, newest section first, as the file has them.
type Log []Section

// Newest is the version of module in the first section that names it.
func (l Log) Newest(module string) (semver.Version, bool) {
	for _, s := range l {
		if v, ok := s.Version(module); ok {
			return v, true
		}
	}
	return semver.Version{}, false
}

var (
	heading = regexp.MustCompile(`^## \[([^\]]+)\]`)
	upgrade = regexp.MustCompile(`^###+ Upgrad`)
	another = regexp.MustCompile(`^#{2,3} `) // ends the text of a note
)

// Read parses the changelog at path. A heading it cannot read, and a file
// with no section, are errors: a check over nothing must not pass.
func Read(path string) (Log, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	l, err := parse(string(b))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return l, nil
}

func parse(text string) (Log, error) {
	var l Log
	inNote := false
	for line := range strings.SplitSeq(text, "\n") {
		if m := heading.FindStringSubmatch(line); m != nil {
			s, err := section(m[1])
			if err != nil {
				return nil, err
			}
			l, inNote = append(l, s), false
			continue
		}
		switch {
		case upgrade.MatchString(line):
			inNote = len(l) > 0
		case another.MatchString(line):
			inNote = false
		case inNote && strings.TrimSpace(line) != "":
			l[len(l)-1].Upgrade += line + "\n"
		}
	}
	if len(l) == 0 {
		return nil, fmt.Errorf("no section: a heading is \"## [0.3.0, sqlstore 0.3.0] - date\"")
	}
	return l, nil
}

// section reads what stands between the brackets of a heading.
func section(in string) (Section, error) {
	s := Section{Heading: in, Releases: map[string]semver.Version{}}
	if in == unreleased {
		return s, nil
	}
	for e := range strings.SplitSeq(in, ", ") {
		if e == EveryModule {
			s.All = true
			continue
		}
		module, v, named := strings.Cut(e, " ")
		if !named {
			module, v = Root, e
		}
		ver, ok := semver.Parse("v" + v)
		if !ok {
			return s, fmt.Errorf("heading [%s]: %q is not \"<version>\", \"<module> <version>\" or %q", in, e, EveryModule)
		}
		s.Releases[module] = ver
	}
	if _, ok := s.Releases[Root]; s.All && !ok {
		return s, fmt.Errorf("heading [%s]: %q needs the version of the root module first", in, EveryModule)
	}
	return s, nil
}
