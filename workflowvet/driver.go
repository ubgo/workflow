package workflowvet

import (
	"errors"
	"fmt"
	"go/ast"
	"go/token"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/tools/go/packages"
)

// Finding is one thing the check has to say.
type Finding struct {
	Pos     token.Position // of the code it is about
	Message string         // what is wrong and what to write instead
	Advice  bool           // it fails nothing
}

// String is the finding as a compiler prints one.
func (f Finding) String() string {
	kind := ""
	if f.Advice {
		kind = "advice: "
	}
	return fmt.Sprintf("%s: %s%s", f.Pos, kind, f.Message)
}

// Options of a check.
type Options struct {
	Dir string   // where the patterns are read; "": here
	Env []string // of the go command that loads the packages; nil: this process's
	// Update writes each package's snapshot of its payload types, unless a
	// change breaks one that Accept does not name.
	Update bool
	Accept []string // keys of accepted changes: "report v2 in"
}

// Check loads packages and returns its findings, in the order of the files.
func Check(opt Options, patterns ...string) ([]Finding, error) {
	mode := packages.NeedName | packages.NeedFiles | packages.NeedSyntax | packages.NeedTypes |
		packages.NeedTypesInfo | packages.NeedImports | packages.NeedDeps | packages.NeedModule
	pkgs, err := packages.Load(&packages.Config{Dir: opt.Dir, Env: opt.Env, Mode: mode}, patterns...)
	if err != nil {
		return nil, err
	}
	var out []Finding
	var errs []error
	for _, p := range pkgs {
		for _, e := range p.Errors {
			errs = append(errs, e)
		}
		if len(p.Errors) > 0 || len(p.Syntax) == 0 {
			continue
		}
		u := &unit{fset: p.Fset, files: written(p), pkg: p.Types, info: p.TypesInfo, report: func(f Finding) { out = append(out, f) }}
		if p.Module != nil {
			u.mod = p.Module.Path
		}
		if u.pkg.Path() == library || len(u.files) == 0 {
			continue // the library's own code is not flow code
		}
		u.index()
		u.flowFuncs(func(_ ast.Node, body *ast.BlockStmt) {
			u.determinism(body)
			u.goroutines(body)
			u.defers(body)
			u.loops(body)
			u.lostChildren(body)
			u.lostErrors(body)
		})
		u.kept()
		u.jobs()
		u.retries()
		u.cutRefunds()
		u.foreignInputs()
		if err := u.checkTypes(filepath.Dir(p.GoFiles[0]), opt); err != nil {
			errs = append(errs, err)
		}
	}
	slices.SortStableFunc(out, func(a, b Finding) int {
		if c := strings.Compare(a.Pos.Filename, b.Pos.Filename); c != 0 {
			return c
		}
		return a.Pos.Offset - b.Pos.Offset
	})
	return out, errors.Join(errs...)
}

// written are a package's files that a person writes.
func written(p *packages.Package) []*ast.File {
	var out []*ast.File
	for _, f := range p.Syntax {
		if !ast.IsGenerated(f) {
			out = append(out, f)
		}
	}
	return out
}
