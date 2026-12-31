package gates

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path"
	"regexp"
	"strings"
	"testing"
)

// docs is what a package still lacks for a reader who sees only its comments.
type docs struct {
	noFile    bool // no doc.go
	noExample bool // no func Example... in its tests
	unsaid    int  // exported names, fields and interface methods without a comment
	history   int  // comments that say how the code came to be
}

// docsOpen lists the packages that are not there yet. A line only shrinks, and
// goes when it is empty; a new package is never put in.
var docsOpen = map[string]docs{
	".":                            {noExample: true, unsaid: 50, history: 37},
	"admin":                        {noExample: true, unsaid: 174, history: 6},
	"bench":                        {history: 5},
	"cli":                          {noExample: true, unsaid: 4},
	"clock":                        {noFile: true, noExample: true, history: 1},
	"codec":                        {noFile: true, noExample: true, unsaid: 2},
	"cron":                         {noFile: true, noExample: true, unsaid: 2},
	"cron/tzdata":                  {noFile: true, noExample: true},
	"engine":                       {noExample: true, unsaid: 2, history: 30},
	"engine/backend":               {noExample: true, unsaid: 94},
	"engine/backendtest":           {noFile: true, noExample: true, history: 23},
	"engine/history":               {noExample: true},
	"engine/limits":                {noExample: true, unsaid: 3},
	"engine/versions":              {noExample: true},
	"examples/internal/hosts":      {history: 3},
	"examples/reference":           {history: 5},
	"filestore":                    {noFile: true, noExample: true, unsaid: 2, history: 2},
	"internal/contracttest":        {history: 27},
	"internal/gates":               {history: 1},
	"journal":                      {noExample: true, unsaid: 298, history: 19},
	"lib/guard":                    {noFile: true, noExample: true},
	"lib/ratelimit":                {noFile: true, noExample: true, unsaid: 2},
	"memory":                       {noFile: true, noExample: true, history: 14},
	"otel":                         {noExample: true, unsaid: 3},
	"recorder":                     {noExample: true, unsaid: 41, history: 1},
	"recorder/recordertest":        {noFile: true, noExample: true},
	"recorder/sqlrecorder":         {noExample: true},
	"recorder/sqlrecorder/sqltest": {history: 41},
	"sentry":                       {noExample: true, unsaid: 7},
	"sqlstore":                     {noExample: true, unsaid: 2, history: 53},
	"sqlstore/enginetest":          {history: 102},
	"sqlstore/outbox":              {noExample: true, unsaid: 5},
	"sqlstore/pgnotify":            {noFile: true, noExample: true},
	"sqlstore/pgxtx":               {noFile: true, noExample: true, unsaid: 2},
	"undo":                         {noFile: true, unsaid: 5, history: 6},
	"update":                       {noFile: true, noExample: true, unsaid: 2},
	"workflowtest":                 {noExample: true, unsaid: 12, history: 5},
	"workflowvet":                  {noExample: true, unsaid: 3},
}

// pastWords are found in a comment that tells a story of the repository, or
// points to a paper that its reader does not have.
var pastWords = regexp.MustCompile(`(?i)\b(fresh |blind |code )?review (round )?\d|\bblind review|\bfresh review|\b(per|by|says) the owner\b|\bowner, 20\d\d|\bcoordinator decision|` +
	`\bdesign (part |section |question )?\d|\bsection \d+\.\d|\(\d{1,2}\.\d{1,2}(\.\d+)?([,;][^)]*)?\)|\([A-Z]{1,2}-?\d+(, ?[A-Z]{1,2}-?\d+)*\)|\bM\d build\b|\bspike\b`)

// TestPackagesAreDocumented: a package is read on pkg.go.dev by somebody who
// has nothing else. It has its comment in doc.go, an Example that runs, a
// comment on each name it exports, and no history in any comment.
func TestPackagesAreDocumented(t *testing.T) {
	found := map[string]*docs{}
	source(t, func(name string, fset *token.FileSet, f *ast.File) {
		dir := path.Dir(name)
		folder := strings.TrimPrefix(dir, ".")
		d := found[dir]
		if d == nil {
			d = &docs{noFile: true, noExample: true}
			found[dir] = d
		}
		allowed := docsOpen[dir]
		for _, c := range f.Comments {
			if m := pastWords.FindString(c.Text()); m != "" {
				if d.history++; d.history > allowed.history {
					t.Errorf("%s: a comment says %q: say what the code does, not how it came to be", fset.Position(c.Pos()), m)
				}
			}
		}
		if strings.HasSuffix(name, "_test.go") {
			for _, x := range f.Decls {
				if fn, ok := x.(*ast.FuncDecl); ok && fn.Recv == nil && strings.HasPrefix(fn.Name.Name, "Example") {
					d.noExample = false
				}
			}
			return
		}
		if l, ok := layerOf(folder); !ok || l == repository || l == experiments || f.Name.Name == "main" || strings.Contains("/"+folder+"/", "/internal/") {
			d.noFile, d.noExample = false, false // nobody outside reads it
			return
		}
		if path.Base(name) == "doc.go" && f.Doc != nil {
			d.noFile = false
		}
		for _, n := range unsaid(f) {
			if d.unsaid++; d.unsaid > allowed.unsaid {
				t.Errorf("%s: %s has no comment: say what it does and when to use it", fset.Position(n.Pos()), n.Name)
			}
		}
	})
	for dir, d := range found {
		allowed := docsOpen[dir]
		if l, ok := layerOf(strings.TrimPrefix(dir, ".")); !ok || l == repository { // its tests alone
			d.noFile, d.noExample = false, false
		}
		if d.noFile && !allowed.noFile {
			t.Errorf("%s has no doc.go with the comment of the package", dir)
		}
		if d.noExample && !allowed.noExample {
			t.Errorf("%s has no Example", dir)
		}
		if !d.noFile && allowed.noFile || !d.noExample && allowed.noExample || d.unsaid < allowed.unsaid || d.history < allowed.history {
			t.Errorf("%s is better than its line in docsOpen: make that %+v", dir, *d)
		}
	}
	for dir := range docsOpen {
		if found[dir] == nil {
			t.Errorf("docsOpen lists %s, which is gone: take it out", dir)
		}
	}
}

// unsaid lists the exported names of a file that have no comment: types,
// functions, methods, constants and variables, the fields of a struct and the
// methods of an interface. One comment over a group of constants does for all.
func unsaid(f *ast.File) (found []*ast.Ident) {
	need := func(n *ast.Ident, comments ...*ast.CommentGroup) {
		if !n.IsExported() {
			return
		}
		for _, c := range comments {
			if c.Text() != "" {
				return
			}
		}
		found = append(found, n)
	}
	for _, d := range f.Decls {
		switch d := d.(type) {
		case *ast.FuncDecl:
			if d.Recv == nil || exportedReceiver(d) {
				need(d.Name, d.Doc)
			}
		case *ast.GenDecl:
			for _, s := range d.Specs {
				switch s := s.(type) {
				case *ast.ValueSpec:
					for _, n := range s.Names {
						need(n, d.Doc, s.Doc, s.Comment)
					}
				case *ast.TypeSpec:
					need(s.Name, d.Doc, s.Doc, s.Comment)
					if !s.Name.IsExported() {
						continue
					}
					var members *ast.FieldList
					switch x := s.Type.(type) {
					case *ast.StructType:
						members = x.Fields
					case *ast.InterfaceType:
						members = x.Methods
					default:
						continue
					}
					for _, m := range members.List {
						for _, n := range m.Names {
							need(n, m.Doc, m.Comment)
						}
					}
				}
			}
		}
	}
	return found
}

func TestUnsaidSeesEveryName(t *testing.T) {
	for code, want := range map[string]int{
		"func F() {}":             1,
		"// F does.\nfunc F() {}": 0,
		"func f() {}":             0,
		"type T int":              1,
		"// T is.\ntype T struct {\n\tA int\n\tb int\n}":                  1,
		"// T is.\ntype T struct {\n\tA, B int // both\n}":                0,
		"// T is.\ntype T interface {\n\tM()\n}":                          1,
		"// T is.\ntype T interface {\n\t// M does.\n\tM()\n}":            0,
		"// t is.\ntype t struct{ A int }\n\nfunc (t) M() {}":             0,
		"// T is.\ntype T int\n\nfunc (*T) M() {}":                        1,
		"// The colours.\nconst (\n\tRed = iota\n\tBlue\n)":               0,
		"const (\n\tRed = iota // like a rose\n\tBlue\n)\n\nvar X, y int": 2,
	} {
		f, err := parser.ParseFile(token.NewFileSet(), "x.go", "package x\n\n"+code, parser.ParseComments)
		if err != nil {
			t.Fatalf("%s: %v", code, err)
		}
		if got := len(unsaid(f)); got != want {
			t.Errorf("%s: %d names without a comment, want %d", code, got, want)
		}
	}
}

func TestPastWordsRefuses(t *testing.T) {
	for text, want := range map[string]bool{
		"runs once (design 4.4)":                 true,
		"runs once (4.2)":                        true,
		"the rule of (C1, C2)":                   true,
		"found in review 12":                     true,
		"the limit is 80 (owner, 2026-12-30)":    true,
		"as section 9.3 says":                    true,
		"runs once, on Postgres 13 and later":    false,
		"the version (1.24) of Go":               true, // say Go 1.24
		"a review by a person before it is sent": false,
		"keeps the owner of the lease":           false,
		"an amount (12 cents)":                   false,
	} {
		if got := pastWords.MatchString(text); got != want {
			t.Errorf("%q: refused %v, want %v", text, got, want)
		}
	}
}
