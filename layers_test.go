package workflow_test

import (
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
	"":                            contract,
	"clock":                       primitives,
	"cron":                        primitives,
	"cron/tzdata":                 primitives,
	"internal/seal":               contract,
	"internal/hostkit":            contract,
	"journal":                     contract,
	"codec":                       contract,
	"filestore":                   contract,
	"workflowtest":                engines,
	"engine":                      engines,
	"engine/backendtest":          engines,
	"memory":                      engines,
	"workflowtest/sqlitetest":     repository,
	"workflowvet":                 operations,
	"workflowvet/cmd/workflowvet": operations,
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
	for _, p := range listPackages(t, true, patterns...) {
		from := strings.TrimPrefix(strings.TrimPrefix(p.ImportPath, root), "/")
		a, ok := layerOf(from)
		if !ok {
			t.Errorf("package %q has no layer: add it to the allow-list in this test, on purpose", from)
			continue
		}
		seen++
		for _, imp := range p.Imports {
			if imp != root && !strings.HasPrefix(imp, root+"/") {
				continue
			}
			to := strings.TrimPrefix(strings.TrimPrefix(imp, root), "/")
			b, ok := layerOf(to)
			if !ok {
				t.Errorf("%q imports %q, which has no layer", from, to)
				continue
			}
			if why := mayImport(from, to, a, b); why != "" {
				t.Errorf("%q imports %q: %s", from, to, why)
			}
		}
	}
	if seen < len(layers) {
		t.Errorf("checked %d packages, the allow-list has %d: a line names a package that is gone", seen, len(layers))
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
