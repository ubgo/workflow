package otel_test

import (
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// allowedImport reports whether a non-test file of this module may import
// path: the standard library, the OpenTelemetry API (never the SDK or an
// exporter) and the workflow core. Anything else would reach every app that
// traces its flows.
func allowedImport(path string) bool {
	first, _, _ := strings.Cut(path, "/")
	if !strings.Contains(first, ".") {
		return true
	}
	switch path {
	case "go.opentelemetry.io/otel/attribute", "go.opentelemetry.io/otel/codes",
		"github.com/ubgo/workflow", "github.com/ubgo/workflow/clock", "github.com/ubgo/workflow/journal":
		return true
	}
	for _, api := range []string{"go.opentelemetry.io/otel/metric", "go.opentelemetry.io/otel/trace"} {
		if path == api || strings.HasPrefix(path, api+"/") {
			return true
		}
	}
	return false
}

func TestImportsAreTheAPIOnly(t *testing.T) {
	checked := 0
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && path != "." {
			// A directory with its own go.mod is another module (sdktest);
			// testdata and hidden directories hold no code of this module.
			if _, err := os.Stat(filepath.Join(path, "go.mod")); err == nil || d.Name() == "testdata" || strings.HasPrefix(d.Name(), ".") {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		for _, imp := range parsed.Imports {
			p, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				return err
			}
			checked++
			if !allowedImport(p) {
				t.Errorf("%s imports %s: the otel module may import only the standard library, the OpenTelemetry API and the workflow core", path, p)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if checked == 0 {
		t.Fatal("no imports checked: the guard reads the wrong directory")
	}
}

// allowedRequire reports whether go.mod may require module path directly:
// the workflow core and the three API modules, never the SDK.
func allowedRequire(path string) bool {
	switch path {
	case "github.com/ubgo/workflow", "go.opentelemetry.io/otel", "go.opentelemetry.io/otel/metric", "go.opentelemetry.io/otel/trace":
		return true
	}
	return false
}

// Every direct require of go.mod is allowed; indirect ones follow from them.
func TestGoModRequires(t *testing.T) {
	b, err := os.ReadFile("go.mod")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), "module github.com/ubgo/workflow/otel\n") {
		t.Fatal("go.mod does not declare github.com/ubgo/workflow/otel: the guard reads the wrong file")
	}
	block, checked := false, 0
	for _, line := range strings.Split(string(b), "\n") {
		l := strings.TrimSpace(line)
		var req string
		switch {
		case strings.HasPrefix(l, "require ("):
			block = true
			continue
		case block && l == ")":
			block = false
			continue
		case block:
			req = l
		case strings.HasPrefix(l, "require "):
			req = strings.TrimPrefix(l, "require ")
		default:
			continue
		}
		if req == "" || strings.HasPrefix(req, "//") || strings.Contains(req, "// indirect") {
			continue
		}
		path, _, _ := strings.Cut(req, " ")
		checked++
		if !allowedRequire(path) {
			t.Errorf("go.mod requires %s directly: the otel module may require only the workflow core and the OpenTelemetry API", path)
		}
	}
	if checked == 0 {
		t.Fatal("no require checked: the guard reads go.mod wrongly")
	}
}

// The rule itself is checked, so a mistake in it does not pass everything.
func TestAllowedImportRefuses(t *testing.T) {
	for path, want := range map[string]bool{
		"context":                                 true,
		"go.opentelemetry.io/otel/trace/noop":     true,
		"go.opentelemetry.io/otel/sdk/trace":      false,
		"go.opentelemetry.io/otel/sdk/metric":     false,
		"go.opentelemetry.io/otel":                false,
		"go.opentelemetry.io/otel/exporters/otlp": false,
		"github.com/ubgo/workflow/engine":         false,
		"go.opentelemetry.io/otel/metricx":        false,
	} {
		if got := allowedImport(path); got != want {
			t.Errorf("allowedImport(%q) = %v, want %v", path, got, want)
		}
	}
}
