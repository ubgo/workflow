package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// write creates the files of a throwaway module tree under root.
func write(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for name, body := range files {
		p := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// TestCheck is the rule both ways on local modules (no network): a library
// whose only use of a module is in a test is flagged, and the same library
// with that test moved out passes.
func TestCheck(t *testing.T) {
	root := t.TempDir()
	write(t, root, map[string]string{
		"helper/go.mod":    "module example.com/helper\n\ngo 1.24\n",
		"helper/helper.go": "package helper\n\nfunc Open() {}\n",
		"lib/go.mod":       "module example.com/lib\n\ngo 1.24\n\nrequire example.com/helper v0.0.0\n\nreplace example.com/helper => ../helper\n",
		"lib/lib.go":       "package lib\n\nfunc Do() {}\n",
		"lib/lib_test.go":  "package lib\n\nimport (\n\t\"testing\"\n\n\t\"example.com/helper\"\n)\n\nfunc TestDo(t *testing.T) { helper.Open(); Do() }\n",
	})
	lib := filepath.Join(root, "lib")
	problems, err := check(lib)
	if err != nil {
		t.Fatal(err)
	}
	if len(problems) != 1 || !strings.Contains(problems[0], "requires example.com/helper, which no library package imports") {
		t.Fatalf("test-only require: problems = %q, want the helper flagged", problems)
	}

	// The fix: the test leaves, so the require goes too.
	if err := os.Remove(filepath.Join(lib, "lib_test.go")); err != nil {
		t.Fatal(err)
	}
	write(t, root, map[string]string{"lib/go.mod": "module example.com/lib\n\ngo 1.24\n"})
	if problems, err := check(lib); err != nil || len(problems) != 0 {
		t.Fatalf("clean module: problems = %q, err = %v", problems, err)
	}

	// A require the library does use passes, and an untidy go.mod is caught.
	write(t, root, map[string]string{
		"lib/go.mod": "module example.com/lib\n\ngo 1.24\n\nrequire example.com/helper v0.0.0\n\nreplace example.com/helper => ../helper\n",
		"lib/lib.go": "package lib\n\nimport \"example.com/helper\"\n\nfunc Do() { helper.Open() }\n",
	})
	if problems, err := check(lib); err != nil || len(problems) != 0 {
		t.Fatalf("used require: problems = %q, err = %v", problems, err)
	}
	write(t, root, map[string]string{"lib/go.mod": "module example.com/lib\n\ngo 1.24\n\nreplace example.com/helper => ../helper\n"})
	problems, err = check(lib)
	if err == nil && (len(problems) == 0 || !strings.Contains(problems[0], "not tidy")) {
		t.Fatalf("missing require: problems = %q, want go.mod not tidy", problems)
	}
}

// TestAllowed: a module with a line in allowed is held to it, for files of
// every build, and a module inside it is not its concern.
func TestAllowed(t *testing.T) {
	const cli, otel, sentry = "github.com/ubgo/workflow/cli", "github.com/ubgo/workflow/otel", "github.com/ubgo/workflow/sentry"
	core := require{Path: "github.com/ubgo/workflow"}
	for _, c := range []struct {
		name, module string
		requires     []require
		file, code   string
		want         string // "" when nothing is wrong
	}{
		{"cli, the standard library", cli, nil, "a.go", `import "net/http"`, ""},
		{"cli, its own package", cli, nil, "cmd/workflow/main.go", `import "github.com/ubgo/workflow/cli"`, ""},
		{"cli, the core", cli, nil, "cmd/workflow/main.go", `import "github.com/ubgo/workflow"`, "cmd/workflow/main.go imports github.com/ubgo/workflow,"},
		{"cli, a require", cli, []require{core}, "a.go", "", "go.mod requires github.com/ubgo/workflow,"},
		{"cli, an indirect require", cli, []require{{"example.com/x", true}}, "a.go", "", "go.mod requires example.com/x,"},
		{"otel, a package below an API", otel, []require{core}, "a.go", `import "go.opentelemetry.io/otel/trace/noop"`, ""},
		{"otel, an indirect require", otel, []require{{"example.com/x", true}}, "a.go", "", ""},
		{"otel, the SDK", otel, nil, "a.go", `import "go.opentelemetry.io/otel/sdk/trace"`, "imports go.opentelemetry.io/otel/sdk/trace,"},
		{"otel, the SDK required", otel, []require{{"go.opentelemetry.io/otel/sdk", false}}, "a.go", "", "requires go.opentelemetry.io/otel/sdk,"},
		{"otel, an exporter", otel, nil, "a.go", `import "go.opentelemetry.io/otel/exporters/otlp"`, "imports go.opentelemetry.io/otel/exporters/otlp,"},
		{"otel, the globals", otel, nil, "a.go", `import "go.opentelemetry.io/otel"`, "imports go.opentelemetry.io/otel,"},
		{"otel, a name that begins like an API", otel, nil, "a.go", `import "go.opentelemetry.io/otel/metricx"`, "imports go.opentelemetry.io/otel/metricx,"},
		{"otel, the engine", otel, nil, "a.go", `import "github.com/ubgo/workflow/engine"`, "imports github.com/ubgo/workflow/engine,"},
		{"sentry, the contract", sentry, []require{core}, "a.go", `import "github.com/ubgo/workflow/journal"`, ""},
		{"sentry, a package of sentry-go", sentry, nil, "a.go", `import "github.com/getsentry/sentry-go/http"`, "imports github.com/getsentry/sentry-go/http,"},
		{"sentry, a file no build has", sentry, nil, "a_plan9.go", "import \"github.com/ubgo/workflow/engine\"", "a_plan9.go imports"},
		{"sentry, a test", sentry, nil, "a_test.go", `import "github.com/ubgo/workflow/engine"`, ""},
	} {
		dir := t.TempDir()
		write(t, dir, map[string]string{
			"doc.go":      "package p\n",
			"in/go.mod":   "module example.com/in\n",
			"in/other.go": "package in\n\nimport \"example.com/anything\"\n",
			c.file:        "package p\n\n" + c.code + "\n",
		})
		got, err := allowed[c.module].problems(dir, c.requires)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if c.want == "" && len(got) != 0 || c.want != "" && (len(got) != 1 || !strings.Contains(got[0], c.want)) {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
	if _, err := allowed[cli].problems(t.TempDir(), nil); err == nil {
		t.Error("a folder without Go files passes")
	}
}

// TestAllowedIsRun: each line of allowed is for a module that is there, and the
// task gives depcheck its folder; otherwise the line would hold nobody.
func TestAllowedIsRun(t *testing.T) {
	const top = "../../../"
	b, err := os.ReadFile(top + "Taskfile.yml")
	if err != nil {
		t.Fatal(err)
	}
	_, args, ok := strings.Cut(string(b), "go run ./internal/tools/depcheck ")
	if !ok || !strings.Contains(string(b), "- task: deps:check\n") {
		t.Fatal("Taskfile.yml does not run depcheck in its check")
	}
	args, _, _ = strings.Cut(args, "'")
	run := map[string]bool{}
	for _, dir := range strings.Fields(args) {
		mod, err := readMod(top + dir)
		if err != nil {
			t.Fatal(err)
		}
		run[mod.Module.Path] = true
	}
	for module := range allowed {
		if !run[module] {
			t.Errorf("task deps:check does not check %s", module)
		}
	}
}
