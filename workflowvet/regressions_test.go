package workflowvet

import (
	"strings"
	"testing"
)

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

func TestRegressStringTag(t *testing.T) {
	s := rep(rvBase, "NAME", "x")
	if got := rvPair(t, s, rep(s, "type R struct { ID int64 }", "type R struct { ID int64 `json:\",string\"` }")); got == "" {
		t.Fatal("5 became \"5\" and the check is silent")
	}
}

func TestRegressPointer(t *testing.T) {
	s := rep(rvBase, "NAME", "x")
	if got := rvPair(t, s, rep(s, "*string", "string")); got == "" {
		t.Fatal("a call input's null became \"\" and the check is silent")
	}
}

func TestRegressOmitAdded(t *testing.T) {
	s := rep(rvBase, "NAME", "x")
	if got := rvPair(t, s, rep(s, "type P struct { ID int64 ;", "type P struct { ID int64 `json:\",omitzero\"`;")); got == "" {
		t.Fatal("a call input's 0 is now left out and the check is silent")
	}
}

func TestRegressCallNamedIn(t *testing.T) {
	s := rep(rvBase, "NAME", "in")
	if got := rvPair(t, s, s); got != "" {
		t.Fatalf("nothing changed: %s", got)
	}
}

func TestRegressEmbedded(t *testing.T) {
	s := rep(rvBase, "NAME", "x") + "\ntype Base struct { A string }\n"
	s = rep(s, "type R struct { ID int64 }", "type R struct { ID int64; Base `json:\",omitempty\"` }")
	if got := rvPair(t, s, rep(s, "Base `json:\",omitempty\"`", "A string")); got != "" {
		t.Fatalf("the same JSON: %s", got)
	}
}

func TestRegressMethodBody(t *testing.T) {
	s := `
type P struct { ID int64 }
type R struct { ID int64 }
type svc struct{}
func (svc) body(ctx workflow.Ctx, in P) (R, error) { return workflow.Do(ctx, "x", act[P, R]{}, in) }
var F = workflow.Define("f", svc{}.body)
`
	if got := rvPair(t, s, rep(s, "type R struct { ID int64 }", "type R struct { Num string }")+"\n"); got == "" {
		t.Fatal("silent")
	} else {
		t.Log(got)
	}
	if got := rvPair(t, rep(s, "(R, error) { return workflow", "(int, error) { _, err := workflow", "in) }", "in); return 0, err }"), rep(s, "(R, error) { return workflow", "(int, error) { _, err := workflow", "in) }", "in); return 0, err }", "type R struct { ID int64 }", "type R struct { Num string }")); got == "" {
		t.Fatal("a call result of a body that is a method was renamed and retyped, and the check is silent")
	}
}
