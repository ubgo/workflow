package gates

import (
	"encoding/json"
	"errors"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// hostCall is code of the app or of a backend, by its type or its type and method: what
// ends a call of it that hangs, and the functions that make it. Without in it may be
// called anywhere.
type hostCall struct {
	ends string
	in   []string
}

const (
	oneLease = "its ctx ends after one lease"
	inline   = "RunInline has no lease: its ctx is that of the call, with the Timeout of it, or ends ten seconds after that of the caller (hostkit.PatientCodec)"
	noCtx    = "nothing, since it gets no ctx: its doc says what one that blocks holds up"
	atOnce   = "it answers at once, from memory: its doc asks for that"
	author   = "nothing: it is code of the flow, which holds its own run, and Drain, as a body does"
	callers  = "the ctx of the caller"
	wrapped  = "the wrappers of the engine: bounding, starter and boundedCodec; for RunInline hostkit.PatientStore"
)

// hostCalls has a line for each piece of such code but the backend's.
var hostCalls = map[string]hostCall{
	// options of the engine
	"journal.Codec.Marshal":        {oneLease + "; " + inline, []string{"codec.go sealPayload", "engine/guard.go Marshal", "hook.go Marshal"}},
	"journal.Codec.Unmarshal":      {oneLease + "; " + inline, []string{"codec.go openPayload", "engine/guard.go Unmarshal", "hook.go Unmarshal"}},
	"journal.KeyHasher.KeyHash":    {oneLease + "; " + inline, []string{"codec.go hashUnder", "engine/guard.go KeyHash", "hook.go KeyHash"}},
	"journal.KeyHasher.KeyHashID":  {atOnce, nil},
	"journal.Codec.Name":           {atOnce, nil},
	"journal.KeyHolder.Holds":      {atOnce, []string{"engine/worker.go codecHas"}},
	"workflow.StartInterceptor":    {oneLease + " for a child and a tick; the ctx of the caller for a start", []string{"engine/start.go intercepted"}},
	"engine.maxOf.fn":              {oneLease, []string{"engine/admit.go caps"}},
	"engine.workerOptions.outside": {oneLease, []string{"engine/admit.go outside", "engine/options.go HeldOutside"}},
	"journal.Observer": {noCtx, []string{
		"engine/notice.go notice", "engine/notice.go notify", "engine/notice.go observer", "hook.go guardHost", "inline_pass.go notifyAll",
	}},
	"journal.PassRequest.Observe":     {noCtx, []string{"history.go put", "hook.go guardHost"}},
	"journal.PassRequest.StandsStill": {noCtx, []string{"branch.go waitLeft", "hook.go guardHost"}},
	"journal.Hooks": {noCtx + "; that of Before is the try's, which nobody ends for it", []string{
		"hook.go before", "hook.go after", "hook.go watchHooks", "engine/notice.go hooksOf",
	}},
	"slog.Logger":        {noCtx, []string{"engine/engine.go logf"}},
	"clock.Clock":        {atOnce, nil},
	"clock.Timer":        {atOnce, nil},
	"clock.Setter":       {atOnce, nil},
	"cron.Schedule.Next": {"its own search: what cron.Parse returns looks a fixed number of years ahead, and no other is given", []string{"define.go Schedule"}},

	// what a pass is given
	"journal.Journal":           {wrapped, nil},
	"journal.Starter":           {wrapped, nil},
	"journal.Driver":            {wrapped, nil},
	"journal.LeaseJudge":        {wrapped, nil},
	"journal.PassRequest.Clock": {wrapped, nil},
	"journal.InlineStore":       {callers + " of RunInline, and ten seconds more (hostkit.PatientStore)", nil},
	"workflow.Host":             {callers, nil},

	// code of the flow's author
	"journal.Child":           {atOnce, nil},
	"workflow.Definition":     {author, nil},
	"workflow.Action":         {author + "; the Timeout of the call ends its ctx", nil},
	"workflow.DryRunner":      {author + "; the Timeout of the call ends its ctx", nil},
	"workflow.Keyed":          {author, nil},
	"workflow.NoEffectAction": {author, nil},
	"workflow.ReadOnlyAction": {author, nil},
	"workflow.RetryPolicy":    {author, nil},
	"workflow.Named":          {atOnce, nil},
	"workflow.Ctx":            {"it is the library's own", nil},
	"seal.Probe":              {"package workflowtest gives it: it notes a finding", nil},
}

// unboundedBackend are the functions of the engine that call a backend outside the
// one lease of engine/guard.go, and why. A call in the worker's own goroutines needs the lease.
var unboundedBackend = map[string]string{
	"engine/admit.go SetLimit":             callers,
	"engine/idle.go listen":                "it listens until the worker stops, in a goroutine of its own, and its ctx ends then",
	"engine/lease.go renew":                "a timer beside it: a renewal that hangs is given up at the fence",
	"engine/operator.go Cancel":            callers,
	"engine/operator.go CancelMatching":    callers,
	"engine/operator.go Move":              callers,
	"engine/operator.go MoveMatching":      callers,
	"engine/operator.go Nodes":             callers,
	"engine/operator.go Paused":            callers,
	"engine/operator.go PlanReset":         callers,
	"engine/operator.go Prune":             callers,
	"engine/operator.go Query":             callers,
	"engine/operator.go Resume":            callers,
	"engine/operator.go giveBackOperator":  callers,
	"engine/operator.go reset":             callers,
	"engine/operator.go resettable":        callers,
	"engine/operator.go setPaused":         callers,
	"engine/operator.go stillAt":           callers,
	"engine/schedule.go DeleteSchedule":    "a boundedScheduler",
	"engine/schedule.go PutSchedule":       "a boundedScheduler",
	"engine/schedule.go Schedules":         "a boundedScheduler",
	"engine/schedule.go fireDue":           "a boundedScheduler",
	"engine/schedule.go fireOne":           "a boundedScheduler",
	"engine/schedule.go putSchedules":      "a boundedScheduler",
	"engine/schedule.go setSchedulePaused": "a boundedScheduler",
	"engine/signal.go deliver":             callers,
	"engine/start.go StartTx":              callers,
	"engine/start.go start":                callers,
	"engine/start.go signalHolder":         callers,
	"engine/versions.go Versions":          callers + "; the worker asks it through call",
	"engine/versions.go lacked":            callers + "; the worker asks it through call",
}

// TestEveryCallOfHostCodeHasAnEnd: a call into code that the engine does not own may hang,
// and one that nothing ended once stopped every worker. So a new one needs a look at
// what ends it, and a line in one of the two tables.
func TestEveryCallOfHostCodeHasAnEnd(t *testing.T) {
	used, usedIn := map[string]bool{}, map[string]bool{}
	for _, dir := range []string{".", "engine"} {
		hostCallsOf(t, dir, func(where, of, what string, bounded bool) {
			if strings.HasPrefix(of, "backend.") {
				if usedIn[where] = usedIn[where] || !bounded; !bounded && unboundedBackend[where] == "" {
					t.Errorf("%s calls %s.%s without the lease of engine/guard.go, and unboundedBackend does not say what ends it", where, of, what)
				}
				return
			}
			key := of + "." + what
			line, ok := hostCalls[key]
			if !ok {
				key = of
				line, ok = hostCalls[key]
			}
			switch used[key] = true; {
			case !ok:
				t.Errorf("%s calls %s.%s, and hostCalls does not say what ends it when it hangs", where, of, what)
			case line.in != nil && !slices.Contains(line.in, where):
				t.Errorf("%s calls %s.%s, and hostCalls does not have that place: %s", where, of, what, line.ends)
			}
		})
	}
	for key := range hostCalls {
		if !used[key] {
			t.Errorf("nothing calls %s any more: take it out of hostCalls", key)
		}
	}
	for where := range unboundedBackend {
		if !usedIn[where] {
			t.Errorf("%s calls no backend without a lease any more: take it out of unboundedBackend", where)
		}
	}
}

// hostCallsOf type-checks the package in dir and calls fn for each call of a method of an
// interface of this module, of a logger, and for each use of a field or a named type
// that is a function; of is the type and what the method or field. bounded says that it is
// made within one lease (engine/guard.go). What only the library has is left out.
func hostCallsOf(t *testing.T, dir string, fn func(where, of, what string, bounded bool)) {
	t.Helper()
	fset := token.NewFileSet()
	var files []*ast.File
	names, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, f)
	}
	info := &types.Info{Uses: map[*ast.Ident]types.Object{}, Selections: map[*ast.SelectorExpr]*types.Selection{}}
	conf := types.Config{Importer: importer.ForCompiler(fset, "gc", exportData(t, "./"+dir))}
	if _, err := conf.Check(root+"/"+dir, fset, files, info); err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		for _, d := range f.Decls {
			decl, ok := d.(*ast.FuncDecl)
			if !ok || decl.Body == nil {
				continue
			}
			where := filepath.ToSlash(fset.Position(decl.Pos()).Filename) + " " + decl.Name.Name
			var within []ast.Node
			ast.Inspect(decl.Body, func(n ast.Node) bool {
				if n == nil {
					within = within[:len(within)-1]
					return true
				}
				within = append(within, n)
				if of, what := hostCodeIn(info, n); of != "" && !isOwn(of, what) {
					fn(where, of, what, slices.ContainsFunc(within, isGuard))
				}
				return true
			})
		}
	}
}

// exportData finds what the go command compiled of the packages that dir imports.
func exportData(t *testing.T, dir string) importer.Lookup {
	t.Helper()
	out, err := exec.Command("go", "list", "-export", "-deps", "-json=ImportPath,Export", dir).Output()
	if err != nil {
		t.Fatal(err)
	}
	files := map[string]string{}
	for d := json.NewDecoder(strings.NewReader(string(out))); ; {
		var p struct{ ImportPath, Export string }
		if err := d.Decode(&p); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		files[p.ImportPath] = p.Export
	}
	return func(path string) (io.ReadCloser, error) { return os.Open(files[path]) }
}

// hostCodeIn names what n calls or reads that is a function a host may have given: a
// method of an interface, a field ("journal.Codec", "Marshal"), or a value of a named
// type ("journal.Observer", ""). "" for anything else.
func hostCodeIn(info *types.Info, n ast.Node) (of, what string) {
	switch n := n.(type) {
	case *ast.SelectorExpr:
		s := info.Selections[n]
		if s == nil {
			return "", ""
		}
		recv := s.Recv()
		if p, ok := recv.Underlying().(*types.Pointer); ok {
			recv = p.Elem()
		}
		of = typeName(recv)
		_, isFunc := s.Type().Underlying().(*types.Signature)
		if of == "slog.Logger" || s.Kind() == types.FieldVal && isFunc || s.Kind() == types.MethodVal && types.IsInterface(recv) {
			return of, n.Sel.Name
		}
	case *ast.CallExpr:
		if id, ok := ast.Unparen(n.Fun).(*ast.Ident); ok {
			if v, ok := info.Uses[id].(*types.Var); ok {
				return typeName(v.Type()), ""
			}
		}
	}
	return "", ""
}

// optionTypes are types of the library that keep functions of the app.
var optionTypes = []string{"engine.options", "engine.workerOptions", "engine.maxOf"}

// isOwn reports whether only the library can have given the function: its type, or the
// method, is not exported, and it is no option.
func isOwn(of, what string) bool {
	_, name, _ := strings.Cut(of, ".")
	return !slices.Contains(optionTypes, of) && (!ast.IsExported(name) || what != "" && !ast.IsExported(what))
}

// typeName is a named type of this module, or the logger, as "package.Name"; "" for others.
func typeName(t types.Type) string {
	named, ok := types.Unalias(t).(*types.Named)
	if !ok || named.Obj().Pkg() == nil {
		return ""
	}
	pkg := named.Obj().Pkg()
	if !strings.HasPrefix(pkg.Path(), root) && pkg.Path() != "log/slog" {
		return ""
	}
	return pkg.Name() + "." + named.Obj().Name()
}

// isGuard reports whether n is a call that gives what it runs the time of one lease.
func isGuard(n ast.Node) bool {
	c, ok := n.(*ast.CallExpr)
	if !ok {
		return false
	}
	switch f := c.Fun.(type) {
	case *ast.Ident:
		return f.Name == "call" || f.Name == "within"
	case *ast.SelectorExpr:
		return f.Sel.Name == "backend" || f.Sel.Name == "write"
	}
	return false
}
