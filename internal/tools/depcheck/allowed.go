package main

import (
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// allow is what one module may use beyond the standard library. Everything it
// uses reaches each app that imports it.
type allow struct {
	// requires are the modules its go.mod may require directly; the indirect
	// ones follow from them. With none, it may have no require at all.
	requires []string
	// imports are the packages its files may import, tests apart. A path that
	// ends in "/..." stands for that package and all below it.
	imports []string
	// tests are indirect requires that no library package uses, but that
	// "go mod tidy" writes for the tests of a dependency.
	tests []string
}

// allowed has the modules whose dependencies are a promise, by module path. A
// module without a line may use what it likes, as long as it uses it.
var allowed = map[string]allow{
	// The CLI speaks to the admin API over HTTP. With the library, even its
	// core, an operator would download more and be tied to one version of the
	// server.
	"github.com/ubgo/workflow/cli": {
		imports: []string{"github.com/ubgo/workflow/cli"},
	},
	// The OpenTelemetry API, never the SDK or an exporter: those are the app's
	// choice.
	"github.com/ubgo/workflow/otel": {
		requires: []string{
			"github.com/ubgo/workflow",
			"go.opentelemetry.io/otel",
			"go.opentelemetry.io/otel/metric",
			"go.opentelemetry.io/otel/trace",
		},
		imports: []string{
			"github.com/ubgo/workflow",
			"github.com/ubgo/workflow/clock",
			"github.com/ubgo/workflow/journal",
			"go.opentelemetry.io/otel/attribute",
			"go.opentelemetry.io/otel/codes",
			"go.opentelemetry.io/otel/metric/...",
			"go.opentelemetry.io/otel/trace/...",
		},
	},
	// sentry-go and the contract. The engine or a backend would come into every
	// app that reports to Sentry.
	"github.com/ubgo/workflow/sentry": {
		requires: []string{"github.com/getsentry/sentry-go", "github.com/ubgo/workflow"},
		imports: []string{
			"github.com/getsentry/sentry-go",
			"github.com/ubgo/workflow",
			"github.com/ubgo/workflow/journal",
		},
		tests: []string{"github.com/google/go-cmp"},
	},
}

// mayImport reports whether a file of the module may import path.
func (a allow) mayImport(path string) bool {
	if first, _, _ := strings.Cut(path, "/"); !strings.Contains(first, ".") {
		return true // the standard library
	}
	return slices.ContainsFunc(a.imports, func(p string) bool {
		tree, below := strings.CutSuffix(p, "/...")
		return path == tree || below && strings.HasPrefix(path, tree+"/")
	})
}

// mayRequire reports whether go.mod may have r.
func (a allow) mayRequire(r require) bool {
	if r.Indirect && len(a.requires) > 0 {
		return true
	}
	return slices.Contains(a.requires, r.Path)
}

// problems returns one line per require and import of the module at dir that a
// does not allow.
func (a allow) problems(dir string, requires []require) ([]string, error) {
	var out []string
	for _, r := range requires {
		if !a.mayRequire(r) {
			out = append(out, "go.mod requires "+r.Path+", which this module may not")
		}
	}
	// Every file is read, whatever system or build tag it is for: go list shows
	// only those of one build.
	files := 0
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if _, err := os.Stat(filepath.Join(path, "go.mod")); err == nil && path != dir {
				return filepath.SkipDir // a module of its own
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		f, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		files++
		for _, imp := range f.Imports {
			p, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				return err
			}
			if a.mayImport(p) {
				continue
			}
			name, err := filepath.Rel(dir, path)
			if err != nil {
				return err
			}
			out = append(out, fmt.Sprintf("%s imports %s, which this module may not", filepath.ToSlash(name), p))
		}
		return nil
	})
	if err == nil && files == 0 {
		err = errors.New("no Go file to check")
	}
	return out, err
}
