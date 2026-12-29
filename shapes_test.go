package workflow

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestGeneratedShapes makes random struct types from a seed, plants one secret
// at a time, and compares the check with what encoding/json really writes
// (design 4.10; M1 blind review 14, B1). What json writes also has every
// required field. Go cannot make types with methods at
// run time, so the types are written as source and compiled with this package
// by an overlay; nothing is written into the repository.
//
//	WORKFLOW_SHAPES_SEED=7 WORKFLOW_SHAPES_COUNT=3000 go test -run TestGeneratedShapes -v .
//
// GOEXPERIMENT and GOTOOLCHAIN choose the json that is compared.
func TestGeneratedShapes(t *testing.T) {
	seed, count := shapesSetting(t, "WORKFLOW_SHAPES_SEED", 1), shapesSetting(t, "WORKFLOW_SHAPES_COUNT", 400)
	root, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	src, overlay := filepath.Join(dir, "shapes.go"), filepath.Join(dir, "overlay.json")
	hasTo := exec.Command("go", "list", "encoding/json/jsontext").Run() == nil // Go 1.27's MarshalJSONTo
	list, err := json.Marshal(map[string]any{"Replace": map[string]string{filepath.Join(root, "zz_shapes_test.go"): src}})
	if err != nil {
		t.Fatal(err)
	}
	for name, b := range map[string][]byte{src: shapesSource(uint64(seed), count, hasTo), overlay: list} {
		if err := os.WriteFile(name, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.CommandContext(t.Context(), "go", "test", "-count=1", "-vet=off", "-v", "-overlay", overlay, "-run", "^TestShapesInside$", ".")
	cmd.WaitDelay = 10 * time.Second
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "shapes: ") {
		t.Fatalf("seed %d, %d types: %v\n%s", seed, count, err, out)
	}
	for _, l := range strings.Split(string(out), "\n") {
		if _, said, ok := strings.Cut(l, "shapes: "); ok {
			t.Logf("seed %d, %d types: %s", seed, count, said)
		}
	}
}

func shapesSetting(t *testing.T, name string, or int) int {
	s := os.Getenv(name)
	if s == "" {
		return or
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 1 {
		t.Fatalf("%s=%q: want a number of 1 or more", name, s)
	}
	return n
}

// shapesSource is the generated file: the types, and a call of checkShapes.
func shapesSource(seed uint64, count int, hasTo bool) []byte {
	r := rand.New(rand.NewPCG(seed, 14))
	one := func(ss ...string) string { return ss[r.IntN(len(ss))] }
	var b strings.Builder
	b.WriteString("package workflow\n\nimport (\n\t\"testing\"\n")
	if hasTo {
		b.WriteString("\t\"encoding/json/jsontext\"\n")
	}
	b.WriteString(")\n\n")
	names := make([]string, count)
	isStruct := make([]bool, count)
	for i := range count {
		names[i] = fmt.Sprintf("%s%d", one("Gx", "gx"), i)
		earlier := func() int { return max(0, i-1-r.IntN(min(max(i, 1), 14))) } // near ones, so shapes nest
		typ := func() string {
			if i == 0 || r.IntN(3) == 0 {
				return one("*mxTok", "string", "int", "any", "*mxTok")
			}
			return one("", "*", "[]", "[2]", "map[string]", "[]*") + names[earlier()]
		}
		if isStruct[i] = r.IntN(8) > 0; !isStruct[i] {
			fmt.Fprintf(&b, "type %s %s\n", names[i], one("[]", "map[string]", "[1]")+typ())
		} else {
			fmt.Fprintf(&b, "type %s struct {\n", names[i])
			used := map[string]bool{}
			for range 1 + r.IntN(4) {
				if i > 0 && r.IntN(2) == 0 {
					j := earlier()
					if r.IntN(25) == 0 && !used[names[i]] { // itself
						j = i
					}
					if used[names[j]] {
						continue
					}
					used[names[j]] = true
					star := one("", "", "*")
					if j == i || !isStruct[j] && star != "" {
						star = map[bool]string{true: "*", false: ""}[j == i]
					}
					fmt.Fprintf(&b, "\t%s%s%s\n", star, names[j], shapesTag(r, 12, i > count/2))
					continue
				}
				f := one("Key", "Need", "N", "M", "hidden")
				if used[f] {
					continue
				}
				used[f] = true
				ft, tag := typ(), shapesTag(r, 4, i > count/2)
				if f == "Need" && (ft == "string" || ft == "int") && r.IntN(2) == 0 { // never null, so what json writes always has it
					tag = " `" + strings.TrimSpace(strings.Trim(tag, " `")+` workflow:"required"`) + "`"
				}
				fmt.Fprintf(&b, "\t%s %s%s\n", f, ft, tag)
			}
			b.WriteString("}\n")
		}
		star := one("", "*")
		switch r.IntN(16) {
		case 0, 1:
			fmt.Fprintf(&b, "func (%s%s) MarshalJSON() ([]byte, error) { return []byte(`\"R\"`), nil }\n", star, names[i])
		case 2, 3:
			fmt.Fprintf(&b, "func (%s%s) MarshalText() ([]byte, error) { return []byte(`R`), nil }\n", star, names[i])
		case 4:
			if hasTo && r.IntN(2) == 0 {
				fmt.Fprintf(&b, "func (%s%s) MarshalJSONTo(e *jsontext.Encoder) error { return e.WriteToken(jsontext.String(`R`)) }\n", star, names[i])
			} else {
				fmt.Fprintf(&b, "func (%s%s) AppendText(b []byte) ([]byte, error) { return append(b, 'R'), nil }\n", star, names[i])
			}
		case 5:
			if r.IntN(4) == 0 {
				fmt.Fprintf(&b, "func (%s%s) WorkflowSecret() {}\n", star, names[i])
			}
		}
	}
	if hasTo {
		b.WriteString("var _ jsontext.Kind\n")
	}
	fmt.Fprintf(&b, "\nfunc TestShapesInside(t *testing.T) {\n\tcheckShapes(t, %d, []any{\n", seed)
	for _, n := range names {
		fmt.Fprintf(&b, "\t\tnew(%s),\n", n)
	}
	b.WriteString("\t})\n}\n")
	return []byte(b.String())
}

// shapesTag is a json tag for one field in n. Only the later half of the types
// has odd ones, so that the earlier half has no such excuse for a refusal.
func shapesTag(r *rand.Rand, n int, odd bool) string {
	if r.IntN(n) > 0 {
		return ""
	}
	tags := []string{"Key", "Need", "N", "M", "Key,omitempty", ",omitempty", "-", "-,", ",omitzero"}
	if odd && r.IntN(4) == 0 {
		tags = []string{"it's", "Key🙂", ",embed", "N,embed", "Key,zzz"}
	}
	return fmt.Sprintf(" `json:\"%s\"`", tags[r.IntN(len(tags))])
}

// checkShapes plants one secret at a time in a value of each type.
func checkShapes(t *testing.T, seed uint64, types []any) {
	r := rand.New(rand.NewPCG(seed, 15))
	leaks, clean := 0, 0
	strict := map[string]int{}
	for _, p := range types {
		typ := reflect.TypeOf(p).Elem()
		for range 4 {
			v := reflect.New(typ)
			var slots []reflect.Value
			shapesFill(r, v.Elem(), 0, &slots)
			if len(slots) == 0 {
				continue
			}
			r.Shuffle(len(slots), func(i, j int) { slots[i], slots[j] = slots[j], slots[i] })
			for _, slot := range slots[:min(len(slots), 6)] {
				secret := mxTok(leakMark)
				slot.Set(reflect.ValueOf(&secret))
				for at, x := range map[string]any{"as is": v.Elem().Interface(), "pointer": v.Interface(), "map": map[string]any{"k": v.Elem().Interface()}} {
					b, jerr := marshal(x) // a method promoted from an embedded nil pointer panics
					leak := strings.Contains(string(b), leakMark)
					_, cerr := canonical(x)
					_, rerr := encodeResult(x)
					refused := errors.Is(cerr, ErrSecret)
					if err := checkRequired(b, typ); jerr == nil && at != "map" && err != nil {
						t.Errorf("%s, %s: %v, though json wrote %s", typ, at, err, b)
					}
					switch {
					case leak && !(refused && errors.Is(rerr, ErrSecret)):
						t.Errorf("%s, %s: SAVED %s", typ, at, b)
					case leak:
						leaks++
					case jerr != nil:
					case refused:
						why := shapesWhy(reflect.ValueOf(x))
						if why == "" {
							t.Errorf("%s, %s: refused for no listed reason (%v), though json writes %s", typ, at, cerr, b)
						}
						strict[why]++
					default:
						clean++
					}
				}
				slot.SetZero()
			}
		}
	}
	fmt.Printf("shapes: %d hold the secret, %d are clean and accepted, clean and refused: %v\n", leaks, clean, strict)
	if leaks < len(types)/4 || clean < len(types)/4 {
		t.Errorf("the types prove little")
	}
}

// shapesFill gives v content, and collects the places a secret can be planted.
func shapesFill(r *rand.Rand, v reflect.Value, depth int, slots *[]reflect.Value) {
	if v.CanAddr() && !v.CanSet() { // unexported: a test may set it all the same
		v = reflect.NewAt(v.Type(), v.Addr().UnsafePointer()).Elem()
	}
	if v.Type() == reflect.TypeFor[*mxTok]() {
		*slots = append(*slots, v)
		return
	}
	deep := depth > 9
	switch v.Kind() {
	case reflect.String:
		v.SetString("s")
	case reflect.Int:
		v.SetInt(1)
	case reflect.Interface:
		if !deep { // a secret behind an interface
			in := new(struct{ P *mxTok })
			v.Set(reflect.ValueOf(in))
			*slots = append(*slots, reflect.ValueOf(in).Elem().Field(0))
		}
	case reflect.Pointer:
		if !deep && r.IntN(8) > 0 {
			v.Set(reflect.New(v.Type().Elem()))
			shapesFill(r, v.Elem(), depth+1, slots)
		}
	case reflect.Slice:
		if !deep {
			v.Set(reflect.MakeSlice(v.Type(), 1, 1))
			shapesFill(r, v.Index(0), depth+1, slots)
		}
	case reflect.Array:
		for i := range v.Len() {
			shapesFill(r, v.Index(i), depth+1, slots)
		}
	case reflect.Map: // its values are not addressable: one that is a pointer is
		v.Set(reflect.MakeMap(v.Type()))
		if e := v.Type().Elem(); !deep {
			x := reflect.New(e).Elem()
			var in []reflect.Value
			shapesFill(r, x, depth+1, &in)
			v.SetMapIndex(reflect.ValueOf("k").Convert(v.Type().Key()), x)
			if e.Kind() == reflect.Pointer && e != reflect.TypeFor[*mxTok]() || e.Kind() == reflect.Slice {
				*slots = append(*slots, in...)
			}
		}
	case reflect.Struct:
		for i := range v.NumField() {
			shapesFill(r, v.Field(i), depth+1, slots)
		}
	}
}

// shapesWhy says why the core may refuse a value that json writes clean, "" for
// no reason design 4.10 lists.
func shapesWhy(v reflect.Value) string {
	seen := map[reflect.Type]bool{}
	var has func(t reflect.Type, what func(reflect.Type) bool) bool
	has = func(t reflect.Type, what func(reflect.Type) bool) bool {
		if seen[t] {
			return false
		}
		seen[t] = true
		if what(t) {
			return true
		}
		switch t.Kind() {
		case reflect.Pointer, reflect.Slice, reflect.Array, reflect.Map:
			return has(t.Elem(), what)
		case reflect.Struct:
			for i := range t.NumField() {
				if has(t.Field(i).Type, what) {
					return true
				}
			}
		}
		return false
	}
	typ := v.Type()
	if typ.Kind() == reflect.Map && typ.Elem().Kind() == reflect.Interface { // the "map" position
		typ = v.MapIndex(reflect.ValueOf("k")).Elem().Type()
	}
	method := func(names ...string) func(reflect.Type) bool {
		return func(t reflect.Type) bool {
			return t != reflect.TypeFor[mxTok]() && t != reflect.TypeFor[*mxTok]() && t.Kind() != reflect.Pointer && slices.ContainsFunc(names, func(n string) bool {
				_, ok := reflect.PointerTo(t).MethodByName(n)
				return ok
			})
		}
	}
	if !shapesWritten(v, trail{}) { // without the fields json hides, nothing is left
		return "shadowed"
	}
	for _, w := range []struct {
		why  string
		what func(reflect.Type) bool
	}{
		{"an odd tag", func(t reflect.Type) bool {
			return t.Kind() == reflect.Struct && shapesOdd(t)
		}},
		{"AppendText or MarshalJSONTo", method("AppendText", "MarshalJSONTo")},
		{"a mark", method("WorkflowSecret")},
	} {
		if clear(seen); has(typ, w.what) {
			return w.why
		}
	}
	return ""
}

func shapesOdd(t reflect.Type) bool {
	for i := range t.NumField() {
		if jsonTag(t.Field(i)).odd {
			return true
		}
	}
	return false
}

// shapesWritten looks for a planted secret in the fields json writes, by its
// own walk (writtenBy), and never where a type writes itself.
func shapesWritten(v reflect.Value, way trail) bool {
	if !v.IsValid() || (v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface) && v.IsNil() {
		return false
	}
	if marked(v.Type()) {
		return true
	}
	if writesItself(v.Type(), v.CanAddr()) {
		return false
	}
	leave, ok := way.enter(v)
	if !ok {
		return false
	}
	defer leave()
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		return shapesWritten(v.Elem(), way)
	case reflect.Slice, reflect.Array:
		for i := range v.Len() {
			if shapesWritten(v.Index(i), way) {
				return true
			}
		}
	case reflect.Map:
		for it := v.MapRange(); it.Next(); {
			if shapesWritten(it.Value(), way) {
				return true
			}
		}
	case reflect.Struct:
		s := structOf(v.Type())
		for _, f := range s.fields {
			if !slices.ContainsFunc(s.written, func(w jsonField) bool {
				return w.StructField.Name == f.StructField.Name && w.Type == f.Type && w.depth == len(f.index)-1
			}) {
				continue
			}
			if shapesWritten(f.in(v), way) {
				return true
			}
		}
	}
	return false
}
