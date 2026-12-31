package workflowvet

import (
	"strings"
	"testing"
)

const branch = `
func side(ctx workflow.Ctx) (string, error) { return workflow.Do(ctx, "side", act[string, string]{}, "x") }
func other(ctx workflow.Ctx) (string, error) { return workflow.Do(ctx, "other", act[string, string]{}, "x") }
func begin(ctx workflow.Ctx) *workflow.Future[string] { return workflow.Go(ctx, side) }
func first(ctx workflow.Ctx, fs ...*workflow.Future[string]) (out string, err error) {
	for _, f := range fs { if out, err = f.Get(ctx); err == nil { return out, nil } }
	return "", err
}
type held struct { f *workflow.Future[string] }
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	BODY
})`

// TestAThrownAwayFuture: a branch whose Future nobody can Get loses its error.
func TestAThrownAwayFuture(t *testing.T) {
	for name, body := range map[string]string{
		"a statement":                 `workflow.Go(ctx, side); return "", nil`,
		"given to _":                  `_ = workflow.Go(ctx, side); return "", nil`,
		"in brackets":                 `_ = (workflow.Go(ctx, side)); return "", nil`,
		"a variable only _ reads":     `f := workflow.Go(ctx, side); _ = f; return "", nil`,
		"var, and only _ reads it":    `var f = workflow.Go(ctx, side); _ = f; return "", nil`,
		"the second of two":           `a, _ := workflow.Go(ctx, side), workflow.Go(ctx, other); return a.Get(ctx)`,
		"assigned to and never read":  `var f *workflow.Future[string]; f = workflow.Go(ctx, side); _ = f; return "", nil`,
		"what a helper began":         `begin(ctx); return "", nil`,
		"in a function inside a flow": `func() { workflow.Go(ctx, side) }(); return "", nil`,
	} {
		t.Run(name, func(t *testing.T) {
			got := advice(t, strings.Replace(branch, "BODY", body, 1))
			if n := strings.Count(got, "its error is lost"); n != 1 || strings.Contains(got, "\n") {
				t.Errorf("want this one advice, got %q", got)
			}
		})
	}
}

// TestAFutureThatIsRead: a race takes the first good result and drops the
// others, which is right, and a Future that is passed on is somebody else's.
func TestAFutureThatIsRead(t *testing.T) {
	const two = `a, b := workflow.Go(ctx, side), workflow.Go(ctx, other); `
	for name, body := range map[string]string{
		"both read":                    two + `if _, err := a.Get(ctx); err != nil { return "", err }; return b.Get(ctx)`,
		"a race, one after the other":  two + `if out, err := a.Get(ctx); err == nil { return out, nil }; return b.Get(ctx)`,
		"a race of either":             two + `if in == "a" { return a.Get(ctx) }; return b.Get(ctx)`,
		"a race in a helper":           two + `return first(ctx, a, b)`,
		"a race over a list":           `fs := []*workflow.Future[string]{workflow.Go(ctx, side), workflow.Go(ctx, other)}; return first(ctx, fs...)`,
		"a race over an appended list": `var fs []*workflow.Future[string]; fs = append(fs, workflow.Go(ctx, side)); return first(ctx, fs...)`,
		"read at once":                 `return workflow.Go(ctx, side).Get(ctx)`,
		"given to a helper":            `return first(ctx, begin(ctx))`,
		"kept in a field":              `h := held{f: workflow.Go(ctx, side)}; return h.f.Get(ctx)`,
		"set in a field":               `var h held; h.f = workflow.Go(ctx, side); return h.f.Get(ctx)`,
		"a named result":               `start := func() (f *workflow.Future[string]) { f = workflow.Go(ctx, side); return }; return start().Get(ctx)`,
		"read in a function":           `f := workflow.Go(ctx, side); get := func() (string, error) { return f.Get(ctx) }; return get()`,
	} {
		t.Run(name, func(t *testing.T) {
			if got := advice(t, strings.Replace(branch, "BODY", body, 1)); got != "" {
				t.Error(got)
			}
		})
	}
}
