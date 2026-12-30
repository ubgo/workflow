// Command readmeversion fails when a page names another version of a
// module than the newest one in the changelog.
//
// Why it exists: the README told readers to install v0.2.5 when v0.2.7 was
// out. Nobody opens the README for a release, so the release has to fail
// until it is right.
//
// It reads three forms: a version alone in a code span (`v0.3.1`, the root
// module), a tag in a code span (`sqlstore/v0.3.1`), and a module or command
// path with a version (github.com/ubgo/workflow/sqlstore@v0.3.1, or @v0.3,
// which takes the newest patch and is right as long as its two numbers are).
// A file that names no version is an error: the check would look at nothing.
// Versions of anything else are written another way, with the name of the
// project in the same code span.
//
// Usage: go run ./examples/internal/doccheck/readmeversion [-changelog FILE] FILE...
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"

	"github.com/ubgo/workflow/examples/internal/changelog"
	"github.com/ubgo/workflow/examples/internal/semver"
)

func main() {
	log := flag.String("changelog", "CHANGELOG.md", "the changelog")
	flag.Parse()
	n, err := run(os.Stdout, *log, flag.Args())
	if err != nil {
		fmt.Fprintln(os.Stderr, "readmeversion:", err)
		os.Exit(1)
	}
	if n > 0 {
		fmt.Fprintf(os.Stderr, "readmeversion: %d old version(s)\n", n)
		os.Exit(1)
	}
}

// named finds a version: groups 1 and 2 are the module and the version of a
// code span, 3 and 4 those of a module path.
var named = regexp.MustCompile("`(?:([a-z0-9/-]+)/)?(v\\d+\\.\\d+\\.\\d+)`" + `|github\.com/ubgo/workflow(/[a-z0-9/-]+)?@(v\d+\.\d+(?:\.\d+)?)`)

// run compares every version the files name with the changelog's and returns
// how many differ.
func run(w io.Writer, log string, files []string) (int, error) {
	if len(files) == 0 {
		return 0, errors.New("no files given")
	}
	l, err := changelog.Read(log)
	if err != nil {
		return 0, err
	}
	bad := 0
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			return bad, err
		}
		found := false
		for i, line := range strings.Split(string(b), "\n") {
			for _, m := range named.FindAllStringSubmatch(line, -1) {
				found = true
				module, _, _ := strings.Cut(m[1]+m[3], "/cmd/") // a command is part of its module
				module, version := strings.TrimPrefix(module, "/"), m[2]+m[4]
				why := differs(l, module, version)
				if why == "" {
					continue
				}
				bad++
				if _, err := fmt.Fprintf(w, "%s:%d: %s: %s\n", f, i+1, m[0], why); err != nil {
					return bad, err
				}
			}
		}
		if !found {
			return bad, fmt.Errorf("%s names no version", f)
		}
	}
	return bad, nil
}

// differs is why version is not module's newest, or "".
func differs(l changelog.Log, module, version string) string {
	newest, ok := l.Newest(module)
	if !ok {
		return "no heading of the changelog names this module"
	}
	if strings.Count(version, ".") == 1 {
		version += fmt.Sprintf(".%d", newest.Patch)
	}
	if v, ok := semver.Parse(version); !ok || v != newest {
		return "the newest in the changelog is " + newest.String()
	}
	return ""
}
