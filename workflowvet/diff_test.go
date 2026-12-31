package workflowvet

import (
	"slices"
	"strings"
	"testing"
)

// Every change of a type is said once, in one order: the old fields by name,
// then the new ones. What ends the look at a field hides what comes after it.
func TestDiffSaysEachChangeInOrder(t *testing.T) {
	str, num := &shape{Kind: "string"}, &shape{Kind: "int"}
	array := func(n int64, of *shape) *shape { return &shape{Kind: "array", Len: n, Elem: of} }
	byKey := func(key string, of *shape) *shape { return &shape{Kind: "map", Key: key, Elem: of} }
	old := &shape{Kind: "object", Fields: map[string]field{
		"a": {Type: array(2, str)},
		"b": {Type: byKey("string", num)},
		"c": {Type: num},
		"d": {Type: &shape{Kind: "float64"}},
		"e": {Type: str},
		"f": {Type: str, OmitZero: true},
		"g": {Type: str},
		"h": {Type: &shape{Kind: "bool"}},
		"k": {Type: &shape{Kind: "bool"}}, // i already stands in for h
	}}
	now := &shape{Kind: "object", Fields: map[string]field{
		"a": {Type: array(3, num)},
		"b": {Type: byKey("int", str)},
		"c": {Type: str, Quoted: true, Required: true},
		"e": {Type: num, OmitZero: true},
		"f": {Type: str},
		"g": {Type: str, Under: true},
		"i": {Type: &shape{Kind: "bool"}, Required: true},
		"j": {Type: num},
	}}
	want := []string{
		"a had 2 elements and now has 3: " + fixVersion,
		"a[] was string and is now int: " + fixVersion,
		"the keys of b were string and are now int: " + fixVersion,
		"b[] was int and is now string: " + fixVersion,
		`field c is now workflow:"required", so a saved payload without it stops its run: ` + fixRequired,
		"field c changed the string option of its json tag, so neither side reads the other's: " + fixVersion,
		"field d (float64) is gone, so older code reads it as empty: " + fixVersion,
		"field e now leaves its zero value out of a saved call input, which stops waiting runs: " + fixInput,
		"e was string and is now int: " + fixVersion,
		"field f no longer leaves its zero value out of a saved call input, which stops waiting runs: " + fixOmit,
		"field g moved into or out of an embedded pointer, which leaves it out of a saved call input when nil and stops waiting runs: " + fixInput,
		"field h (bool) is now called i, so each side reads the other's as empty: " + fixVersion,
		"field k (bool) is gone, so older code reads it as empty: " + fixVersion,
		`field i is new and workflow:"required", so a saved payload without it stops its run: ` + fixRequired,
		"field j (int) is new in a saved call input and writes bytes at its zero value, which stops waiting runs: " + fixOmit,
	}
	if got := diff(old, now, "", true); !slices.Equal(got, want) {
		t.Errorf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}
