package workflow_test

import (
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"testing"
)

// layer is a package's place: it may import its own layer and lower ones.
type layer int

const (
	primitives  layer = iota // time and cron maths, no I/O
	contract                 // the author API, the journal seam, inline running
	engines                  // the shared engine, the in-memory backend, the test tools
	backends                 // durable storage
	libraries                // workflow styles, on the contract only
	operations               // running it in production, checking flow code
	repository               // the repository's own tools and examples: no library imports them
	experiments              // x/: no promise, and nothing stable imports it
)

// layers is the allow-list, as data. A new package gets its line here, with
// its layer, or the test fails: a package with no clear layer is found at
// review.
var layers = map[string]layer{
	"":                                contract,
	"clock":                           primitives,
	"cron":                            primitives,
	"cron/tzdata":                     primitives,
	"internal/seal":                   contract,
	"internal/hostkit":                contract,
	"journal":                         contract,
	"codec":                           contract,
	"filestore":                       contract,
	"workflowtest":                    engines,
	"engine":                          engines,
	"engine/backend":                  engines,
	"engine/backendtest":              engines,
	"engine/history":                  engines,
	"engine/internal/lookup":          engines,
	"engine/internal/ticks":           engines,
	"engine/limits":                   engines,
	"engine/versions":                 engines,
	"memory":                          engines,
	"workflowtest/sqlitetest":         repository,
	"sqlstore":                        backends,
	"sqlstore/internal/decl":          backends,
	"sqlstore/internal/sqliteconn":    backends,
	"sqlstore/enginetest":             repository,
	"sqlstore/enginetest/onsql":       repository,
	"sqlstore/enginetest/outbox":      repository,
	"sqlstore/outbox":                 backends,
	"sqlstore/pgnotify":               backends,
	"sqlstore/pgxtx":                  backends,
	"workflowvet":                     operations,
	"workflowvet/cmd/workflowvet":     operations,
	"undo":                            libraries,
	"update":                          libraries,
	"lib/ratelimit":                   libraries,
	"lib/guard":                       libraries,
	"engine/libtest":                  repository,
	"admin":                           operations,
	"cli":                             operations,
	"cli/cmd/workflow":                operations,
	"cli/e2e":                         repository,
	"otel":                            operations,
	"otel/sdktest":                    repository,
	"sentry":                          operations,
	"recorder":                        operations,
	"recorder/recordertest":           operations,
	"recorder/sqlrecorder":            operations,
	"recorder/sqlrecorder/sqlitetest": repository,
	"recorder/sqlrecorder/sqltest":    repository,
}

// layerPrefixes cover the modules whose packages all share one layer.
var layerPrefixes = map[string]layer{
	"examples/": repository,
	"x/":        experiments,
}

func layerOf(pkg string) (layer, bool) {
	if l, ok := layers[pkg]; ok {
		return l, true
	}
	for p, l := range layerPrefixes {
		if strings.HasPrefix(pkg+"/", p) {
			return l, true
		}
	}
	return 0, false
}

// mayImport is the import rule between two packages of this repository.
func mayImport(from, to string, a, b layer) string {
	switch {
	case b == experiments && a != experiments:
		return "nothing stable imports x/"
	case b == repository && a != repository:
		return "no library imports the repository's tools"
	case a == libraries && b != libraries && b > contract:
		return "a library stands on the contract alone, never on the engine"
	case a == operations && b == backends || a == operations && b == libraries:
		return "operations stand on the engine, never on one backend or library"
	case a == backends && b == backends && family(from) != family(to):
		return "backends never import each other"
	case b > a:
		return "a package never imports a higher layer"
	}
	return ""
}

// testImportAllowed lists, as data, the few imports a package's test files
// make that its own files may not. Design part 9 states the layer rule for
// packages and says nothing about their tests, so each line here is a known
// exception, kept as small as one importing package and one imported package,
// with the reason. A line no test file needs any more fails TestImportRules,
// so the list cannot grow stale.
var testImportAllowed = map[[2]string]string{
	// regressions_test.go (package workflow_test) checks the contract with
	// workflowtest.Check and workflowtest.Replay, which sit one layer up
	// beside the engine (design 9.1, L2).
	{"", "workflowtest"}: "the root's external tests use workflowtest's Check and Replay",
}

// importKinds names where an import comes from: the package's own files, its
// in-package tests or its external tests.
const (
	ownFiles      = ""
	inPkgTests    = " (test)"
	externalTests = " (external test)"
)

// storageNeedsNoEngine is the rule for a backend's own files: of the engine's
// layer they know the contract with storage alone, so an app that keeps runs in
// a database and starts none loads no engine. Its tests may use the engine.
func storageNeedsNoEngine(to string, a, b layer) string {
	if a == backends && b == engines && to != "engine/backend" {
		return "a backend knows the engine by engine/backend alone"
	}
	return ""
}

// violations is every import of p that breaks the rule, one line each, and
// the test allowances it used. Test files are held to the same rule as the
// package they test, so a rule a test breaks is found, not trusted. Imports
// from outside this repository are deps_test.go's concern.
func violations(from string, a layer, p goPackage) (bad []string, used [][2]string) {
	for _, l := range []struct {
		kind  string
		paths []string
	}{{ownFiles, p.Imports}, {inPkgTests, p.TestImports}, {externalTests, p.XTestImports}} {
		for _, imp := range l.paths {
			if imp != root && !strings.HasPrefix(imp, root+"/") {
				continue
			}
			to := strings.TrimPrefix(strings.TrimPrefix(imp, root), "/")
			b, ok := layerOf(to)
			if !ok {
				bad = append(bad, fmt.Sprintf("%q%s imports %q, which has no layer", from, l.kind, to))
				continue
			}
			why := mayImport(from, to, a, b)
			if why == "" && l.kind == ownFiles {
				why = storageNeedsNoEngine(to, a, b)
			}
			if why == "" {
				continue
			}
			if pair := [2]string{from, to}; l.kind != ownFiles && testImportAllowed[pair] != "" {
				used = append(used, pair)
				continue
			}
			bad = append(bad, fmt.Sprintf("%q%s imports %q: %s", from, l.kind, to, why))
		}
	}
	return bad, used
}

// family is the module a backend's packages share.
func family(pkg string) string {
	f, _, _ := strings.Cut(pkg, "/")
	return f
}

func TestImportRules(t *testing.T) {
	mods, err := exec.Command("go", "list", "-m").Output()
	if err != nil {
		t.Fatal(err)
	}
	var patterns []string
	for _, m := range strings.Fields(string(mods)) {
		patterns = append(patterns, m+"/...")
	}
	seen := 0
	needed := map[[2]string]bool{}
	for _, p := range listPackages(t, true, patterns...) {
		from := strings.TrimPrefix(strings.TrimPrefix(p.ImportPath, root), "/")
		a, ok := layerOf(from)
		if !ok {
			t.Errorf("package %q has no layer: add it to the allow-list in this test, on purpose", from)
			continue
		}
		seen++
		bad, used := violations(from, a, p)
		for _, b := range bad {
			t.Error(b)
		}
		for _, u := range used {
			needed[u] = true
		}
	}
	if seen < len(layers) {
		t.Errorf("checked %d packages, the allow-list has %d: a line names a package that is gone", seen, len(layers))
	}
	for pair := range testImportAllowed {
		if !needed[pair] {
			t.Errorf("the test allowance %q importing %q is used by no test file: remove it", pair[0], pair[1])
		}
	}
}

// A test file that breaks the rule fails it, and a test allowance covers test
// files only, never the package's own files.
func TestImportRulesCheckTests(t *testing.T) {
	for _, c := range []struct {
		name, from string
		a          layer
		p          goPackage
		bad        int
	}{
		{"in-package test", "undo", libraries, goPackage{TestImports: []string{root + "/engine"}}, 1},
		{"external test", "lib/guard", libraries, goPackage{XTestImports: []string{root + "/memory"}}, 1},
		{"test into x/", "engine", engines, goPackage{XTestImports: []string{root + "/x/graph"}}, 1},
		{"test into an unknown package", "update", libraries, goPackage{XTestImports: []string{root + "/nowhere"}}, 1},
		{"allowance on own files", "", contract, goPackage{Imports: []string{root + "/workflowtest"}}, 1},
		{"allowance on an external test", "", contract, goPackage{XTestImports: []string{root + "/workflowtest"}}, 0},
		{"allowance is one pair only", "", contract, goPackage{XTestImports: []string{root + "/engine"}}, 1},
		{"backend into the engine", "sqlstore", backends, goPackage{Imports: []string{root + "/engine/backend", root + "/engine"}}, 1},
		{"backend into the suite", "sqlstore/outbox", backends, goPackage{Imports: []string{root + "/engine/backendtest"}}, 1},
		{"a backend's test into the engine", "sqlstore", backends, goPackage{TestImports: []string{root + "/engine"}, XTestImports: []string{root + "/engine/backendtest"}}, 0},
		{"integration package", "engine/libtest", repository, goPackage{XTestImports: []string{root + "/engine", root + "/memory", root + "/update", root + "/lib/guard"}}, 0},
	} {
		if bad, _ := violations(c.from, c.a, c.p); len(bad) != c.bad {
			t.Errorf("%s: %d violations %q, want %d", c.name, len(bad), bad, c.bad)
		}
	}
}

// engineSuites are the packages at the engine that are test tools: they import
// what they test, and hold one file a rule.
var engineSuites = []string{"engine/backendtest", "engine/libtest", "workflowtest"}

// The engine and the packages beside it import what this table says and nothing
// else of ours: the layer rule lets packages of one layer import each other, and
// here that would undo the split. Storage knows engine/backend alone; who reads
// the store for an operator does not know the engine, nor another reader. Test
// files are free.
func TestEngineImports(t *testing.T) {
	const backend, lookup = "engine/backend", "engine/internal/lookup"
	allowed := map[string][]string{
		"engine":                {"", "clock", "journal", "internal/hostkit", "internal/seal", backend, lookup, "engine/internal/ticks", "engine/limits", "engine/versions"},
		backend:                 {"", "journal"},
		"engine/history":        {"", "journal", backend, lookup},
		"engine/limits":         {"", "journal", backend, lookup},
		"engine/versions":       {"", "journal", backend, lookup},
		lookup:                  {"", backend},
		"engine/internal/ticks": {"", "cron", backend},
		"memory":                {"", "clock", "journal", backend},
	}
	for _, p := range listPackages(t, true, root+"/engine/...", root+"/memory") {
		from := strings.TrimPrefix(p.ImportPath, root+"/")
		if slices.Contains(engineSuites, from) {
			continue
		}
		may, ok := allowed[from]
		if !ok {
			t.Errorf("package %s has no line in this table: say what it may import", from)
			continue
		}
		delete(allowed, from)
		for _, imp := range p.Imports {
			if imp != root && !strings.HasPrefix(imp, root+"/") {
				continue
			}
			if to := strings.TrimPrefix(strings.TrimPrefix(imp, root), "/"); !slices.Contains(may, to) {
				t.Errorf("%s imports %q", from, to)
			}
		}
	}
	for from := range allowed {
		t.Errorf("the table names %s, which is gone", from)
	}
}

// The seam imports nothing of ours, and the contract only what it stands on.
func TestContractImports(t *testing.T) {
	allowed := map[string][]string{
		root + "/journal":       nil,
		root + "/internal/seal": nil,
		// hostkit is filled in by the root when it loads, so the engine and
		// memory reach the codec and saved-error rules without the root
		// exporting them.
		root + "/internal/hostkit": {root + "/journal"},
		root:                       {root + "/clock", root + "/cron", root + "/journal", root + "/internal/seal", root + "/internal/hostkit"},
	}
	for _, p := range listPackages(t, true, root, root+"/journal", root+"/internal/seal", root+"/internal/hostkit") {
		for _, imp := range p.Imports {
			if strings.HasPrefix(imp, root) && !slices.Contains(allowed[p.ImportPath], imp) {
				t.Errorf("%s imports %s", p.ImportPath, imp)
			}
		}
	}
}

// The rule itself is checked, so a mistake in it does not pass everything.
func TestImportRuleRefuses(t *testing.T) {
	for _, c := range []struct {
		from, to string
		a, b     layer
		refused  bool
	}{
		{"clock", "", primitives, contract, true},
		{"", "engine", contract, engines, true},
		{"undo", "engine", libraries, engines, true},
		{"undo", "", libraries, contract, false},
		{"engine", "x/graph", engines, experiments, true},
		{"x/hatchet", "sqlstore", experiments, backends, false},
		{"sqlstore", "redis", backends, backends, true},
		{"sqlstore/outbox", "sqlstore", backends, backends, false},
		{"admin", "engine", operations, engines, false},
		{"admin", "sqlstore", operations, backends, true},
		{"", "examples", contract, repository, true},
	} {
		if got := mayImport(c.from, c.to, c.a, c.b) != ""; got != c.refused {
			t.Errorf("%q importing %q: refused %v, want %v", c.from, c.to, got, c.refused)
		}
	}
}
