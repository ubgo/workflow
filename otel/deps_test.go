package otel_test

import (
	"go/parser"
	"go/token"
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
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), f, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, imp := range parsed.Imports {
			path, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				t.Fatal(err)
			}
			checked++
			if !allowedImport(path) {
				t.Errorf("%s imports %s: the otel module may import only the standard library, the OpenTelemetry API and the workflow core", f, path)
			}
		}
	}
	if checked == 0 {
		t.Fatal("no imports checked: the guard reads the wrong directory")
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
