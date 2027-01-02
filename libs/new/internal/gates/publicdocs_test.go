package gates

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// TestPublicDocsNameNothingHidden: pkg.go.dev does not show an unexported name,
// so the comment of an exported one must not send its reader to it. It says the
// thing itself, such as the number, or stands in the body of the function.
func TestPublicDocsNameNothingHidden(t *testing.T) {
	fset := token.NewFileSet()
	packages := map[string][]*ast.File{}
	source(t, func(name string, s *token.FileSet, f *ast.File) {
		fset = s
		dir := path.Dir(name)
		l, ok := layerOf(strings.TrimPrefix(dir, "."))
		if !ok || l == repository || l == experiments || strings.HasSuffix(name, "_test.go") ||
			f.Name.Name == "main" || strings.Contains("/"+dir+"/", "/internal/") {
			return
		}
		packages[dir] = append(packages[dir], f)
	})
	if len(packages) < 20 {
		t.Fatalf("only %d packages found: the search looks in the wrong place", len(packages))
	}
	for _, files := range packages {
		for _, h := range hiddenInDocs(files) {
			t.Errorf("%s: the comment of %s names %s, which nobody outside the package can see: say what it is, or move the sentence into the body",
				fset.Position(h.at), h.of, h.name)
		}
	}
}

// hidden is one unexported name in a public comment.
type hidden struct {
	at       token.Pos
	of, name string
}

// comment is one that pkg.go.dev shows, with the names its reader sees beside it:
// the parameters.
type comment struct {
	of    string
	text  *ast.CommentGroup
	shown []string
}

// nameInText is a word, or two joined by a dot: Store.whole.
var nameInText = regexp.MustCompile(`[A-Za-z_]\w*(\.[A-Za-z_]\w*)*`)

// hiddenInDocs finds the unexported names of a package in its public comments. A
// single word counts only when it is written as no English word is (claimMax, not
// claim), and a word after a dot when a type before it has it. Indented lines
// are code, whose variables are its own.
func hiddenInDocs(files []*ast.File) (found []hidden) {
	names, members := map[string]bool{}, map[string]bool{}
	for _, f := range files {
		collectNames(f, names, members)
	}
	for _, f := range files {
		for _, c := range publicComments(f) {
			for _, line := range strings.Split(c.text.Text(), "\n") {
				if strings.HasPrefix(line, "\t") || strings.HasPrefix(line, " ") && !strings.HasPrefix(strings.TrimSpace(line), "-") {
					continue
				}
				for _, w := range nameInText.FindAllString(line, -1) {
					single := !strings.Contains(w, ".") && names[w] && !ast.IsExported(w) && strings.ToLower(w) != w && !slices.Contains(c.shown, w)
					if single || members[w] {
						found = append(found, hidden{c.text.Pos(), c.of, w})
					}
				}
			}
		}
	}
	return found
}

// collectNames adds the unexported names a file declares to names, and the
// unexported methods and fields of a type to members, as Type.name.
func collectNames(f *ast.File, names, members map[string]bool) {
	member := func(of string, n *ast.Ident) {
		if !n.IsExported() {
			names[n.Name], members[of+"."+n.Name] = true, true
		}
	}
	for _, d := range f.Decls {
		switch d := d.(type) {
		case *ast.FuncDecl:
			if recv, _, ok := strings.Cut(declName(d), "."); ok {
				member(recv, d.Name)
			} else {
				names[d.Name.Name] = true
			}
		case *ast.GenDecl:
			for _, s := range d.Specs {
				switch s := s.(type) {
				case *ast.ValueSpec:
					for _, n := range s.Names {
						names[n.Name] = true
					}
				case *ast.TypeSpec:
					names[s.Name.Name] = true
					for _, m := range membersOf(s) {
						for _, n := range m.Names {
							member(s.Name.Name, n)
						}
					}
				}
			}
		}
	}
}

// membersOf are the fields of a struct type or the methods of an interface.
func membersOf(s *ast.TypeSpec) []*ast.Field {
	switch x := s.Type.(type) {
	case *ast.StructType:
		return x.Fields.List
	case *ast.InterfaceType:
		return x.Methods.List
	}
	return nil
}

// publicComments are the comments of a file that pkg.go.dev shows.
func publicComments(f *ast.File) (out []comment) {
	add := func(of string, shown []string, texts ...*ast.CommentGroup) {
		for _, c := range texts {
			if c != nil {
				out = append(out, comment{of, c, shown})
			}
		}
	}
	add("the package", nil, f.Doc)
	for _, d := range f.Decls {
		switch d := d.(type) {
		case *ast.FuncDecl:
			if d.Name.IsExported() && (d.Recv == nil || exportedReceiver(d)) {
				add(declName(d), paramNames(d.Type), d.Doc)
			}
		case *ast.GenDecl:
			for _, s := range d.Specs {
				switch s := s.(type) {
				case *ast.ValueSpec:
					if slices.ContainsFunc(s.Names, (*ast.Ident).IsExported) {
						add(s.Names[0].Name, nil, d.Doc, s.Doc, s.Comment)
					}
				case *ast.TypeSpec:
					if !s.Name.IsExported() {
						continue
					}
					add(s.Name.Name, nil, d.Doc, s.Doc, s.Comment)
					for _, m := range membersOf(s) {
						if len(m.Names) > 0 && !m.Names[0].IsExported() {
							continue
						}
						var shown []string
						if fn, ok := m.Type.(*ast.FuncType); ok {
							shown = paramNames(fn)
						}
						add("a member of "+s.Name.Name, shown, m.Doc, m.Comment)
					}
				}
			}
		}
	}
	return out
}

// paramNames are the names a function's signature shows.
func paramNames(fn *ast.FuncType) (names []string) {
	for _, list := range []*ast.FieldList{fn.Params, fn.Results} {
		if list == nil {
			continue
		}
		for _, p := range list.List {
			for _, n := range p.Names {
				names = append(names, n.Name)
			}
		}
	}
	return names
}

func TestHiddenNamesAreSeen(t *testing.T) {
	const names = "\n\nconst claimMax = 100\n\nfunc claim() {}\n\ntype S struct{ inUse int }\n\nfunc (S) whole() {}\n"
	for code, want := range map[string]int{
		"// F takes claimMax runs.\nfunc F() {}":                         1,
		"// F reads all, as S.whole does.\nfunc F() {}":                  1,
		"// F makes a claim on the whole S.\nfunc F() {}":                0, // plain words
		"// f takes claimMax runs.\nfunc f() {}":                         0, // nobody sees it
		"// F takes claimMax runs.\nfunc F(claimMax int) {}":             0, // its own parameter
		"// F is called so:\n//\n//\tclaimMax := 3\nfunc F() {}":         0, // code
		"// T is.\ntype T struct {\n\tA int // at most claimMax\n}":      1,
		"// T is.\ntype T struct {\n\ta int // at most claimMax\n}":      0,
		"// T is.\ntype T interface {\n\t// M asks inUse.\n\tM()\n}":     1,
		"// The limits.\nconst (\n\tA = 1 // below claimMax\n\tB = 2\n)": 1,
		"// F does.\nfunc F() {\n\t// claimMax at most\n}":               0,
	} {
		f, err := parser.ParseFile(token.NewFileSet(), "x.go", "// Package x is.\npackage x\n\n"+code+names, parser.ParseComments)
		if err != nil {
			t.Fatalf("%s: %v", code, err)
		}
		if got := hiddenInDocs([]*ast.File{f}); len(got) != want {
			t.Errorf("%s: found %v, want %d", code, got, want)
		}
	}
}
