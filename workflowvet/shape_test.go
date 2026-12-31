package workflowvet

import (
	"strings"
	"testing"
)

func TestSnapshotStringTag(t *testing.T) {
	s := rep(rvBase, "NAME", "x")
	if got := rvPair(t, s, rep(s, "type R struct { ID int64 }", "type R struct { ID int64 `json:\",string\"` }")); got == "" {
		t.Fatal("5 became \"5\" and the check is silent")
	}
}

func TestSnapshotPointer(t *testing.T) {
	s := rep(rvBase, "NAME", "x")
	if got := rvPair(t, s, rep(s, "*string", "string")); got == "" {
		t.Fatal("a call input's null became \"\" and the check is silent")
	}
}

func TestSnapshotOmitAdded(t *testing.T) {
	s := rep(rvBase, "NAME", "x")
	if got := rvPair(t, s, rep(s, "type P struct { ID int64 ;", "type P struct { ID int64 `json:\",omitzero\"`;")); got == "" {
		t.Fatal("a call input's 0 is now left out and the check is silent")
	}
}

func TestSnapshotEmbedded(t *testing.T) {
	s := rep(rvBase, "NAME", "x") + "\ntype Base struct { A string }\n"
	s = rep(s, "type R struct { ID int64 }", "type R struct { ID int64; Base `json:\",omitempty\"` }")
	if got := rvPair(t, s, rep(s, "Base `json:\",omitempty\"`", "A string")); got != "" {
		t.Fatalf("the same JSON: %s", got)
	}
}

func TestSnapshotShadowedField(t *testing.T) {
	s := rep(rvBase, "NAME", "x") + "\ntype Base struct { ID int64 }\n"
	s = rep(s, "type R struct { ID int64 }", "type R struct { ID int64; Base }")
	if got := rvPair(t, s, rep(s, "type R struct { ID int64;", "type R struct { ID string;")); got == "" {
		t.Error("ID went from a number to a string and the check is silent")
	}
}

func TestSnapshotPointerOmitted(t *testing.T) {
	s := rep(rvBase, "NAME", "x", "Note *string", "Note string `json:\",omitempty\"`")
	if got := rvPair(t, s, rep(s, "Note string", "Note *string")); got != "" {
		t.Errorf("unset is left out before and after: %s", got)
	}
}

// Of two embedded fields with one name, encoding/json uses the tagged one, or
// neither.
func TestSnapshotEmbeddedNameClash(t *testing.T) {
	for _, c := range []struct {
		a, b, from, to string
		told           bool
	}{
		{"ID int64", "ID int64", "type A struct { ID int64 }", "type A struct { ID string }", false},
		{"X int64 `json:\"ID\"`", "ID int64", "type B struct { ID int64 }", "type B struct { ID string }", false},
		{"X int64 `json:\"ID\"`", "ID int64", "type A struct { X int64", "type A struct { X string", true},
	} {
		s := rep(rvBase, "NAME", "x", "type R struct { ID int64 }", "type R struct { A; B }") + "\ntype A struct { " + c.a + " }\ntype B struct { " + c.b + " }\n"
		if got := rvPair(t, s, rep(s, c.from, c.to)); (got != "") != c.told {
			t.Errorf("%s to %s: %q", c.from, c.to, got)
		}
	}
}

// A pointer to a zero was written under omitempty; the plain zero is not.
func TestSnapshotPointerToPlainOmitted(t *testing.T) {
	s := rep(rvBase, "NAME", "x", "Note *string", "Note *string `json:\",omitempty\"`")
	if got := rvPair(t, s, rep(s, "Note *string", "Note string")); !strings.Contains(got, "leaves it out") {
		t.Errorf("%q", got)
	}
}

const r4Input = `
type Base struct { A string }
type P struct { ID int64 ; Base }
type R struct { ID int64 }
var F = workflow.Define("f", func(ctx workflow.Ctx, in P) (R, error) {
	return workflow.Do(ctx, "x", act[P, R]{}, in)
})
`

func TestSnapshotInputNowNull(t *testing.T) {
	small := rep(r4Input, "ID int64 ; Base", "ID int32 ; Base") // its values read into an any, its unset one is null
	if got := rvPair(t, small, rep(small, "ID int32 ; Base", "ID any ; Base")); got == "" {
		t.Error("an unset int32 of a call input was 0 and is null, and the check is silent")
	}
	if got := rvPair(t, r4Input, rep(r4Input, "type R struct { ID int64 }", "type R struct { ID any }")); got == "" {
		t.Error("a 64-bit number read into an any comes back as another, and the check is silent")
	}
	if got := rvPair(t, r4Input, rep(r4Input, "ID int64 ; Base", "ID any ; Base")); got == "" {
		t.Error("an unset field of a call input was 0 and is null, and the check is silent")
	}
}

func TestSnapshotEmbeddedPointer(t *testing.T) {
	if got := rvPair(t, r4Input, rep(r4Input, "ID int64 ; Base", "ID int64 ; *Base")); got == "" {
		t.Error(`a call input wrote "A":"" and leaves it out now, and the check is silent`)
	}
}

func TestSnapshotRecursiveTypeRenamed(t *testing.T) {
	s := `
type Node struct { Name string ; Kids []Node }
var F = workflow.Define("f", func(ctx workflow.Ctx, in Node) (int, error) { return 0, nil })
`
	if got := rvPair(t, s, rep(s, "Node", "Tree")); got != "" {
		t.Errorf("only the Go name changed, the JSON is the same: %s", got)
	}
}

// A slice, a map and an any are null when unset, as a pointer is.
func TestSnapshotNullEitherWay(t *testing.T) {
	s := rep(r4Input, "ID int64 ; Base", "ID int64 ; L []string ; Base")
	if got := rvPair(t, s, rep(s, "L []string", "L *[]string")); got != "" {
		t.Errorf("null before and after: %s", got)
	}
	if got := rvPair(t, s, rep(s, "L []string", "L any")); got != "" {
		t.Errorf("null before and after: %s", got)
	}
	s = rep(s, "L []string", "L int32 `json:\",omitempty\"`")
	if got := rvPair(t, s, rep(s, "L int32", "L any")); got != "" {
		t.Errorf("unset is left out before and after: %s", got)
	}
}

const numberTypes = `
type P struct { A string; F FIELD }
type R struct { X RES }
var sig = workflow.NewSignal[S]("go")
type S struct { V SIGF }
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	r, err := workflow.Do(ctx, "x", act[P, R]{}, P{A: in})
	_ = r
	if err != nil { return "", err }
	_, err = workflow.Wait(ctx, "w", sig)
	return "", err
}, workflow.Accepts(sig))
`

func TestJSONNumberIsNotAString(t *testing.T) {
	r := newRelease(t)
	check := func(field string, o Options) int {
		src := strings.Replace(app, `"time"`, "\"encoding/json\"\n\t\"time\"", 1) + "\nvar _ json.Number\n"
		r.write("app.go", src+rep(numberTypes, "FIELD", field, "RES", "int", "SIGF", "int"))
		o.Dir, o.Env = r.dir, alone()
		found, err := Check(o, ".")
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, f := range found {
			if !f.Advice {
				n++
			}
		}
		return n
	}
	if n := check("json.Number", Options{Update: true}); n != 0 {
		t.Fatalf("setup: %d findings", n)
	}
	if check("string", Options{}) == 0 {
		t.Error("json.Number became string and nothing was said")
	}
}
