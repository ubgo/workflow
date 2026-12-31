package contracttest

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"log/slog"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/journal"
)

// watched keeps every value a pass hands to the store, so a test can look
// for a payload in the clear in any write.
type watched struct {
	journal.InlineStore
	mu     sync.Mutex
	writes []any
	runs   map[journal.RunID]bool
}

func (w *watched) keep(run journal.RunID, v any) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.writes = append(w.writes, v)
	w.runs[run] = true
}

func (w *watched) Put(ctx context.Context, run journal.RunID, l journal.Lease, recs ...journal.Record) error {
	w.keep(run, recs)
	return w.InlineStore.Put(ctx, run, l, recs...)
}

func (w *watched) Reset(ctx context.Context, run journal.RunID, l journal.Lease, req journal.ResetRequest) ([]journal.Change, error) {
	w.keep(run, req)
	return w.InlineStore.Reset(ctx, run, l, req)
}

func (w *watched) Deliver(ctx context.Context, run journal.RunID, sig journal.Record) ([]journal.Change, error) {
	w.keep(run, sig)
	return w.InlineStore.Deliver(ctx, run, sig)
}

func (w *watched) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	w.keep(req.Run, req)
	return w.InlineStore.Begin(ctx, req)
}

func (w *watched) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	w.keep(s.Run, s)
	return w.InlineStore.Settle(ctx, l, s)
}

// inClear walks v and names each string or byte slice that holds secret.
func inClear(v reflect.Value, path, secret string, out *[]string) {
	switch v.Kind() {
	case reflect.String:
		if strings.Contains(v.String(), secret) {
			*out = append(*out, path)
		}
	case reflect.Slice:
		if v.Type().Elem().Kind() == reflect.Uint8 {
			if strings.Contains(string(v.Bytes()), secret) {
				*out = append(*out, path)
			}
			return
		}
		fallthrough
	case reflect.Array:
		for i := range v.Len() {
			inClear(v.Index(i), path+"["+string(rune('0'+i%10))+"]", secret, out)
		}
	case reflect.Map:
		for it := v.MapRange(); it.Next(); {
			inClear(it.Key(), path+".key", secret, out)
			inClear(it.Value(), path+"."+it.Key().String(), secret, out)
		}
	case reflect.Pointer, reflect.Interface:
		if !v.IsNil() {
			inClear(v.Elem(), path, secret, out)
		}
	case reflect.Struct:
		for i := range v.NumField() {
			inClear(v.Field(i), path+"."+v.Type().Field(i).Name, secret, out)
		}
	}
}

// Under an encrypting codec no payload reaches the store in the clear,
// whatever kind of record carries it: a run's input and output, a Do's input
// and result, a Run's result, a Call child's input and output, a Spawn's
// items, outputs and group end, a signal and the Wait that takes it, a
// child's end, progress, an Event's attributes, and the next generation's
// input (design 4.10). Both every write and every run as it ends up stored are
// read, so records the journal writes itself (a child's end in its parent)
// are covered too. Error text is saved in plain by design (4.6), so no
// secret is put in one.
func TestNoPayloadInTheClear(t *testing.T) {
	const secret = plantedSecret
	key := func(id string, b byte) codec.Key {
		return codec.Key{ID: id, Secret: []byte(strings.Repeat(string(b), 32))}
	}
	c, err := codec.Encrypted(codec.JSON(), codec.Keys{Seal: []codec.Key{key("s1", 1)}, Hash: []codec.Key{key("h1", 9)}})
	if err != nil {
		t.Fatal(err)
	}
	w := &watched{InlineStore: journal.NewMemoryJournal(), runs: map[journal.RunID]bool{}}
	echo := keyedAct("echo", func(_ context.Context, in string) (string, error) { return in + " done", nil })
	child := workflow.Define("seal-child", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "c", echo, in)
	})
	sig := workflow.NewSignal[string]("s")
	var fl workflow.Flow[string, string]
	fl = workflow.Define("seal", func(ctx workflow.Ctx, in string) (string, error) {
		if workflow.Info(ctx).Generation == 1 {
			if _, err := workflow.Do(ctx, "do", echo, in); err != nil {
				return "", err
			}
			if _, err := workflow.Run(ctx, "run", func(context.Context) (string, error) { return secret + " run", nil }); err != nil {
				return "", err
			}
			if _, err := workflow.Call(ctx, "call", child, secret+" call"); err != nil {
				return "", err
			}
			g, err := workflow.Spawn(ctx, "spawn", child, []string{secret + " one", secret + " two"}, workflow.ReportEach())
			if err != nil {
				return "", err
			}
			if _, err := workflow.Wait(ctx, "ended", g.Ended()); err != nil {
				return "", err
			}
			if _, err := workflow.Wait(ctx, "done", g.Done()); err != nil {
				return "", err
			}
			if _, err := workflow.Wait(ctx, "w", sig); err != nil {
				return "", err
			}
			if err := workflow.Progress(ctx, secret+" progress"); err != nil {
				return "", err
			}
			if err := workflow.Event(ctx, "ev", "a line", workflow.Attrs(slog.String("card", secret))); err != nil {
				return "", err
			}
			return "", fl.ContinueAsNew(ctx, secret+" next")
		}
		return in + " out", nil
	}, workflow.Accepts(sig))
	answers := workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte(`"` + secret + ` signal"`), nil })
	out, err := workflow.RunInline(context.Background(), fl, secret+" in", workflow.Store(journal.WithCodec(w, c)), workflow.RunIDOf("r"), answers)
	var found []string
	w.mu.Lock()
	defer w.mu.Unlock()
	for i, v := range w.writes {
		inClear(reflect.ValueOf(v), "write "+reflect.TypeOf(v).String()+"#"+string(rune('0'+i%10)), secret, &found)
	}
	for run := range w.runs {
		if v, verr := w.View(context.Background(), run); verr == nil {
			inClear(reflect.ValueOf(v), "view "+string(run), secret, &found)
		}
	}
	for _, f := range found {
		t.Errorf("in the clear: %s", f)
	}
	if err != nil || !strings.Contains(out, secret) || len(w.runs) < 4 {
		t.Fatalf("%q %v, %d runs written", out, err, len(w.runs))
	}
}

// Every payload a pass saves is sealed by one function, sealPayload (design
// 4.10): a codec's Marshal is called there and in the wrapper that guards
// host code (hostCodec), nowhere else, so no path writes user data around
// the seal.
func TestOneSealPath(t *testing.T) {
	files, err := filepath.Glob("../../*.go")
	if err != nil {
		t.Fatal(err)
	}
	sealed := false
	allowed := map[string]bool{"sealPayload": true, "hostCodec.Marshal": true}
	fset := token.NewFileSet()
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, f, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range file.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			name := fn.Name.Name
			if fn.Recv != nil {
				typ := fn.Recv.List[0].Type
				if s, ok := typ.(*ast.StarExpr); ok {
					typ = s.X
				}
				if id, ok := typ.(*ast.Ident); ok {
					name = id.Name + "." + name
				}
			}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				sel, ok := call.Fun.(*ast.SelectorExpr)
				if !ok || sel.Sel.Name != "Marshal" {
					return true
				}
				if pkg, ok := sel.X.(*ast.Ident); ok && pkg.Name == "json" {
					return true
				}
				sealed = sealed || name == "sealPayload"
				if !allowed[name] {
					t.Errorf("%s: %s calls a codec's Marshal: seal through sealPayload", fset.Position(call.Pos()), name)
				}
				return true
			})
		}
	}
	if !sealed {
		t.Error("sealPayload calls no codec: this test read the wrong files")
	}
}
