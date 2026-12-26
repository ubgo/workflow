package workflow_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
)

const root = "github.com/ubgo/workflow"

// goPackage is what go list says about one package.
type goPackage struct {
	ImportPath   string
	Standard     bool
	Module       *struct{ Path string }
	Imports      []string
	TestImports  []string
	XTestImports []string
}

// listPackages runs go list; without the workspace it sees the root module
// alone.
func listPackages(t *testing.T, workspace bool, args ...string) []goPackage {
	t.Helper()
	cmd := exec.Command("go", append([]string{"list", "-json=ImportPath,Standard,Module,Imports,TestImports,XTestImports"}, args...)...)
	if !workspace {
		cmd.Env = append(os.Environ(), "GOWORK=off")
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list %v: %v\n%s", args, err, stderr.String())
	}
	var pkgs []goPackage
	for d := json.NewDecoder(bytes.NewReader(out)); ; {
		var p goPackage
		if err := d.Decode(&p); errors.Is(err, io.EOF) {
			return pkgs
		} else if err != nil {
			t.Fatal(err)
		}
		pkgs = append(pkgs, p)
	}
}

// The root module needs nothing beyond the standard library: an app that
// imports the contract alone downloads one module. Every package of it, tests
// included, is held to that.
func TestRootModuleIsStdlibOnly(t *testing.T) {
	mod, err := os.ReadFile("go.mod")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(mod), "module "+root+"\n") {
		t.Fatal("this is not the root module's go.mod")
	}
	for _, line := range strings.Split(string(mod), "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "require") {
			t.Errorf("the root module has %q: move the package that needs it into a module of its own", line)
		}
	}
	for _, p := range listPackages(t, false, "-deps", "-test", root+"/...") {
		inModule := p.Module != nil && p.Module.Path == root || strings.HasPrefix(p.ImportPath, root)
		if !p.Standard && !inModule && !strings.HasSuffix(p.ImportPath, ".test") {
			t.Errorf("the root module imports %s", p.ImportPath)
		}
	}
}
