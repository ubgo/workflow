package workflowvet

import (
	"encoding/json"
	"fmt"
	"go/token"
	"go/types"
	"math/rand/v2"
	"reflect"
	"testing"
)

// member is one field of a random type, for the compiler's view of it and for
// the program's.
type member struct {
	name, json string
	kind       int
	omit       bool
}

var kinds = []struct {
	go1 reflect.Type
	vet types.Type
}{
	{reflect.TypeFor[string](), types.Typ[types.String]},
	{reflect.TypeFor[bool](), types.Typ[types.Bool]},
	{reflect.TypeFor[int16](), types.Typ[types.Int16]},
	{reflect.TypeFor[int64](), types.Typ[types.Int64]},
	{reflect.TypeFor[uint8](), types.Typ[types.Uint8]},
	{reflect.TypeFor[float64](), types.Typ[types.Float64]},
	{reflect.TypeFor[[]string](), types.NewSlice(types.Typ[types.String])},
	{reflect.TypeFor[map[string]int64](), types.NewMap(types.Typ[types.String], types.Typ[types.Int64])},
	{reflect.TypeFor[any](), types.Universe.Lookup("any").Type()},
}

func (m member) tag() string {
	t := m.json
	if m.omit {
		t += ",omitempty"
	}
	return fmt.Sprintf(`json:%q`, t)
}

func build(ms []member) (reflect.Type, types.Type) {
	var fs []reflect.StructField
	var vs []*types.Var
	var tags []string
	for _, m := range ms {
		fs = append(fs, reflect.StructField{Name: m.name, Type: kinds[m.kind].go1, Tag: reflect.StructTag(m.tag())})
		vs = append(vs, types.NewField(token.NoPos, nil, m.name, kinds[m.kind].vet, false))
		tags = append(tags, m.tag())
	}
	return reflect.StructOf(fs), types.NewStruct(vs, tags)
}

// edit makes the next release of a type: fields added, removed, renamed and
// retyped.
func edit(r *rand.Rand, ms []member) []member {
	out := append([]member{}, ms...)
	for range 1 + r.IntN(2) {
		switch i := r.IntN(len(out)); r.IntN(4) {
		case 0:
			out = append(out, member{fmt.Sprintf("N%d", len(out)+10), fmt.Sprintf("n%d", len(out)+10), r.IntN(len(kinds)), r.IntN(2) == 0})
		case 1:
			if len(out) > 1 {
				out = append(out[:i], out[i+1:]...)
			}
		case 2:
			out[i].json += "x"
		case 3:
			out[i].kind = r.IntN(len(kinds))
		}
	}
	return out
}

// fill sets every field to a value that is not its zero, large where it may be.
func fill(v reflect.Value) {
	for i := range v.NumField() {
		f := v.Field(i)
		switch f.Kind() {
		case reflect.String:
			f.SetString("text")
		case reflect.Bool:
			f.SetBool(true)
		case reflect.Int16, reflect.Int64:
			f.SetInt(1<<(f.Type().Bits()-2) + 1)
		case reflect.Uint8:
			f.SetUint(200)
		case reflect.Float64:
			f.SetFloat(1.5)
		case reflect.Slice:
			f.Set(reflect.ValueOf([]string{"a"}))
		case reflect.Interface:
			f.Set(reflect.ValueOf("text"))
		case reflect.Map:
			f.Set(reflect.ValueOf(map[string]int64{"k": 1 << 40}))
		}
	}
}

// Whatever the run-time decode would lose silently or refuse, in either
// direction, the type check flags before the deploy: random types, random
// edits, the real encoding/json against the check. And in a call's input,
// whatever would change the saved bytes of a value that did not change.
func TestTheCheckFlagsWhatDecodingLoses(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	lost, flagged := 0, 0
	for range 20_000 {
		var ms []member
		for i := range 1 + r.IntN(4) {
			ms = append(ms, member{fmt.Sprintf("F%d", i), fmt.Sprintf("f%d", i), r.IntN(len(kinds)), r.IntN(2) == 0})
		}
		next := edit(r, ms)
		oldGo, oldVet := build(ms)
		newGo, newVet := build(next)
		said := diff(shapeOf(oldVet, nil), shapeOf(newVet, nil), "", false)
		saidInput := diff(shapeOf(oldVet, nil), shapeOf(newVet, nil), "", true)
		if len(said) > 0 {
			flagged++
		}
		unset, _ := json.Marshal(reflect.New(oldGo).Interface())
		unsetNow, _ := json.Marshal(reflect.New(newGo).Interface())
		if canonical(t, unset) != canonical(t, unsetNow) && len(saidInput) == 0 {
			t.Fatalf("%v as %v writes other bytes for one unset value, and the check says nothing\n%s\n%s", oldGo, newGo, unset, unsetNow)
		}
		old := reflect.New(oldGo)
		fill(old.Elem())
		b, err := json.Marshal(old.Interface())
		if err != nil {
			t.Fatal(err)
		}
		now := reflect.New(newGo)
		err = json.Unmarshal(b, now.Interface())
		bad := err != nil
		var was, is map[string]json.RawMessage
		back, _ := json.Marshal(now.Interface())
		_ = json.Unmarshal(b, &was) // both are objects this test just wrote
		_ = json.Unmarshal(back, &is)
		for k, v := range was { // a field the old bytes hold that the new code cannot hand on
			if string(is[k]) != string(v) {
				bad = true
			}
		}
		if bad {
			lost++
			if len(said) == 0 {
				t.Fatalf("%v read as %v loses data (%v) and the check says nothing\n%s\n%s", oldGo, newGo, err, b, back)
			}
			continue
		}
		// The same value, with what is new left at zero: do its bytes stay?
		if canonical(t, b) != canonical(t, back) && len(saidInput) == 0 {
			t.Fatalf("%v as %v writes other bytes for one value, and the check says nothing\n%s\n%s", oldGo, newGo, b, back)
		}
	}
	if lost < 1000 || flagged < 1000 {
		t.Fatalf("%d of 20,000 edits lost data and %d were flagged: the test proves little", lost, flagged)
	}
}

func canonical(t *testing.T, b []byte) string {
	t.Helper()
	var x map[string]any
	if err := json.Unmarshal(b, &x); err != nil {
		t.Fatal(err)
	}
	out, err := json.Marshal(x)
	if err != nil {
		t.Fatal(err)
	}
	return string(out)
}
