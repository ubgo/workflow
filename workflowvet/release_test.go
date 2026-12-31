package workflowvet

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// release is one state of a small app: the check reads it, and keeps its
// snapshot between states, as commits do.
type release struct {
	t   *testing.T
	dir string
}

func newRelease(t *testing.T) *release {
	t.Helper()
	lib, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	r := &release{t, t.TempDir()}
	r.write("go.mod", "module example.com/app\n\ngo 1.24.0\n\nrequire github.com/ubgo/workflow v0.0.0\n\nreplace github.com/ubgo/workflow => "+lib+"\n")
	return r
}

func (r *release) write(name, text string) {
	r.t.Helper()
	if err := os.WriteFile(filepath.Join(r.dir, name), []byte(text), 0o644); err != nil {
		r.t.Fatal(err)
	}
}

const app = `package app

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
)

var _ = time.Now
var _ cron.Spec
var _ context.Context

type act[In, Out any] struct{}

func (act[In, Out]) Name() string                        { return "act" }
func (act[In, Out]) Run(context.Context, In) (o Out, err error) { return }
`

// check runs one state of the app and returns its errors as one text.
func (r *release) check(flows string, opt Options) string {
	r.t.Helper()
	r.write("app.go", app+flows)
	opt.Dir, opt.Env = r.dir, alone()
	found, err := Check(opt, ".")
	if err != nil {
		r.t.Fatal(err)
	}
	var out []string
	for _, f := range found {
		if !f.Advice {
			out = append(out, f.Message)
		}
	}
	return strings.Join(out, "\n")
}

// alone keeps the test modules out of this repository's workspace.
func alone() []string { return append(os.Environ(), "GOWORK=off", "GOFLAGS=-mod=mod") }

const rvBase = `
type P struct { ID int64 ; Note *string }
type R struct { ID int64 }
var F = workflow.Define("f", func(ctx workflow.Ctx, in P) (R, error) {
	return workflow.Do(ctx, "NAME", act[P, R]{}, in)
})
`

func rvPair(t *testing.T, a, b string) string {
	r := newRelease(t)
	if got := r.check(a, Options{Update: true}); got != "" {
		t.Fatal("setup: ", got)
	}
	return r.check(b, Options{})
}

// rep replaces each pair in turn
func rep(s string, p ...string) string { return strings.NewReplacer(p...).Replace(s) }

// advice is all the check says about flows, as one text.
func advice(t *testing.T, flows string) string {
	r := newRelease(t)
	r.write("app.go", app+flows)
	found, err := Check(Options{Dir: r.dir, Env: alone()}, "./...")
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, f := range found {
		out = append(out, f.String())
	}
	return strings.Join(out, "\n")
}

func adviceOn(t *testing.T, s string) string {
	r := newRelease(t)
	head := strings.Replace(app, `"time"`, "\"sync\"\n\t\"time\"", 1) + "\nvar _ sync.Mutex\n"
	r.write("app.go", head+s)
	found, err := Check(Options{Dir: r.dir, Env: alone()}, ".")
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, f := range found {
		out = append(out, f.String())
	}
	return strings.Join(out, "\n")
}
