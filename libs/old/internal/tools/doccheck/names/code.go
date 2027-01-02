package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path"
	"path/filepath"
	"strings"
)

// module is the path that every package of the repository begins with.
const module = "github.com/ubgo/workflow"

// code has every package of the repository by its folder, "" for the root.
type code map[string]*pkg

// pkg is what the files of a folder declare, tests and hidden names left out.
type pkg struct {
	name    string
	names   map[string]*named
	members map[string]bool // the fields and methods of all its types
}

// named is one exported name of a package. A type has members too.
type named struct {
	members map[string]bool
	from    []origin // the types it embeds or stands for: it has their members too
	foreign bool     // one of those is of somebody else, so nobody here knows its members
}

// origin is a type by its package, as a folder, and its name.
type origin struct{ dir, name string }

// read fills c with the packages below root.
func (c code) read(root string) error {
	fset := token.NewFileSet()
	return filepath.WalkDir(root, func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if b := d.Name(); name != root && (strings.HasPrefix(b, ".") || b == "testdata" || b == "node_modules") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			return nil
		}
		f, err := parser.ParseFile(fset, name, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		if f.Name.Name == "main" {
			return nil // nobody can import it
		}
		rel, err := filepath.Rel(root, filepath.Dir(name))
		if err != nil {
			return err
		}
		dir := strings.TrimPrefix(filepath.ToSlash(rel), ".")
		if c[dir] == nil {
			c[dir] = &pkg{name: f.Name.Name, names: map[string]*named{}, members: map[string]bool{}}
		}
		c[dir].add(f, dir)
		return nil
	})
}

// name is the entry of a name, made when it is new.
func (p *pkg) entry(name string) *named {
	if p.names[name] == nil {
		p.names[name] = &named{members: map[string]bool{}}
	}
	return p.names[name]
}

// add takes what one file declares.
func (p *pkg) add(f *ast.File, dir string) {
	imports := map[string]string{} // by the name in the file: the folder, or "-" for a package of somebody else
	for _, i := range f.Imports {
		full := strings.Trim(i.Path.Value, `"`)
		short := path.Base(full)
		if i.Name != nil {
			short = i.Name.Name
		}
		if rest, ours := strings.CutPrefix(full, module); ours && (rest == "" || rest[0] == '/') {
			imports[short] = strings.TrimPrefix(rest, "/")
		} else {
			imports[short] = "-"
		}
	}
	member := func(t *named, name string) {
		if ast.IsExported(name) {
			t.members[name], p.members[name] = true, true
		}
	}
	comesFrom := func(t *named, x ast.Expr) {
		switch x := bare(x).(type) {
		case *ast.Ident:
			t.from = append(t.from, origin{dir, x.Name})
		case *ast.SelectorExpr:
			if id, ok := x.X.(*ast.Ident); ok && imports[id.Name] != "-" {
				t.from = append(t.from, origin{imports[id.Name], x.Sel.Name})
			} else {
				t.foreign = true
			}
		}
	}
	for _, d := range f.Decls {
		switch d := d.(type) {
		case *ast.FuncDecl:
			if d.Recv == nil {
				p.entry(d.Name.Name)
			} else if id, ok := bare(d.Recv.List[0].Type).(*ast.Ident); ok {
				member(p.entry(id.Name), d.Name.Name)
			}
		case *ast.GenDecl:
			for _, s := range d.Specs {
				switch s := s.(type) {
				case *ast.ValueSpec:
					for _, n := range s.Names {
						p.entry(n.Name)
					}
				case *ast.TypeSpec:
					t := p.entry(s.Name.Name)
					var list *ast.FieldList
					switch x := s.Type.(type) {
					case *ast.StructType:
						list = x.Fields
					case *ast.InterfaceType:
						list = x.Methods
					default:
						comesFrom(t, x)
						continue
					}
					for _, m := range list.List {
						for _, n := range m.Names {
							member(t, n.Name)
						}
						if len(m.Names) == 0 {
							if id := last(m.Type); id != "" {
								member(t, id)
							}
							comesFrom(t, m.Type)
						}
					}
				}
			}
		}
	}
}

// bare is the name of a type without its pointer and its type arguments.
func bare(x ast.Expr) ast.Expr {
	for {
		switch y := x.(type) {
		case *ast.StarExpr:
			x = y.X
		case *ast.ParenExpr:
			x = y.X
		case *ast.IndexExpr:
			x = y.X
		case *ast.IndexListExpr:
			x = y.X
		default:
			return x
		}
	}
}

// last is the name that an embedded type has as a field.
func last(x ast.Expr) string {
	switch x := bare(x).(type) {
	case *ast.Ident:
		return x.Name
	case *ast.SelectorExpr:
		return x.Sel.Name
	}
	return ""
}

// has reports whether the package exports the name, or the type and its member. What a
// member has itself is not looked at.
func (c code) has(p *pkg, parts []string) bool {
	if len(parts) == 0 || !ast.IsExported(parts[0]) {
		return false
	}
	t := p.names[parts[0]]
	return t != nil && (len(parts) == 1 || c.member(t, parts[1], map[*named]bool{}))
}

// member reports whether a type has the member, itself or from a type it embeds.
func (c code) member(t *named, name string, seen map[*named]bool) bool {
	if seen[t] {
		return false
	}
	seen[t] = true
	if t.members[name] || t.foreign {
		return true
	}
	for _, o := range t.from {
		if p := c[o.dir]; p != nil && p.names[o.name] != nil && c.member(p.names[o.name], name, seen) {
			return true
		}
	}
	return false
}
