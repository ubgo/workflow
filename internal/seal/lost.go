package seal

import (
	"encoding"
	"encoding/json"
	"fmt"
	"reflect"
)

// Lost compares a call's live result with its decoded copy, and names the
// first field that is not the same ("Items[2].note"; "" is the value itself).
// A type with an Equal method decides for itself, so a time.Time that only
// lost its monotonic reading is the same. So does a type that writes its own
// JSON and has a Cmp method, such as a big.Int: how it keeps a number inside is
// its own affair.
//
// In an unexported field a nil list or map is the same as an empty one. An
// unexported field whose own type has Equal is still compared field by field,
// since nothing may call it there: give the type around it an Equal.
func Lost(live, saved any) (field string, lost bool) {
	return comparison{}.differ(reflect.ValueOf(live), reflect.ValueOf(saved), "")
}

// comparison holds the pairs of pointers, lists and maps that were met. Each is compared
// once: a tree whose decoder gives every node its parent back holds itself, and has more
// ways through it than anyone can walk.
type comparison map[pair]bool

// pair is where two values are kept, how long they are and what they are: a struct and
// its first field are in one place.
type pair struct {
	a, b uintptr
	n    int
	t    reflect.Type
}

// met reports whether the two were compared before, or are being compared.
func (c comparison) met(a, b reflect.Value) bool {
	p := pair{a: a.Pointer(), b: b.Pointer(), t: a.Type()}
	if a.Kind() == reflect.Slice {
		p.n = a.Len()
	}
	was := c[p]
	c[p] = true
	return was
}

func (c comparison) differ(a, b reflect.Value, at string) (string, bool) {
	if !a.IsValid() || !b.IsValid() || a.Type() != b.Type() {
		return at, a.IsValid() != b.IsValid() || a.IsValid()
	}
	if same, ok := ownAnswer(a, b); ok {
		return at, !same
	}
	switch a.Kind() {
	case reflect.Pointer, reflect.Interface:
		if a.IsNil() || b.IsNil() {
			return at, a.IsNil() != b.IsNil()
		}
		if a.Kind() == reflect.Pointer && c.met(a, b) {
			return "", false
		}
		return c.differ(a.Elem(), b.Elem(), at)
	case reflect.Struct:
		for i := range a.NumField() {
			name := a.Type().Field(i).Name
			if at != "" {
				name = at + "." + name
			}
			if f, lost := c.differ(a.Field(i), b.Field(i), name); lost {
				return f, true
			}
		}
		return "", false
	case reflect.Slice, reflect.Array:
		if a.Kind() == reflect.Slice && oneNil(a, b) || a.Len() != b.Len() {
			return at, true
		}
		if a.Kind() == reflect.Slice && c.met(a, b) {
			return "", false
		}
		for i := range a.Len() {
			if f, lost := c.differ(a.Index(i), b.Index(i), fmt.Sprintf("%s[%d]", at, i)); lost {
				return f, true
			}
		}
		return "", false
	case reflect.Map:
		if oneNil(a, b) || a.Len() != b.Len() {
			return at, true
		}
		if c.met(a, b) {
			return "", false
		}
		for it := a.MapRange(); it.Next(); {
			in := fmt.Sprintf("%s[%v]", at, it.Key())
			other := b.MapIndex(it.Key())
			if !other.IsValid() {
				return in, true
			}
			if f, lost := c.differ(it.Value(), other, in); lost {
				return f, true
			}
		}
		return "", false
	case reflect.Func, reflect.Chan, reflect.UnsafePointer: // never saved: only nil comes back as it was
		return at, a.IsZero() != b.IsZero()
	}
	return at, !a.Equal(b)
}

// oneNil reports whether one of two lists or maps is nil and the other is not, where the
// flow can see that: not in an unexported field, in which a computed big.Int of 0 keeps an
// empty list, and one that was read keeps none.
func oneNil(a, b reflect.Value) bool { return a.CanInterface() && a.IsNil() != b.IsNil() }

var (
	jsonWriter = reflect.TypeFor[json.Marshaler]()
	textWriter = reflect.TypeFor[encoding.TextMarshaler]()
)

// ownAnswer asks a type's own Equal(T) bool, or the Cmp(T) int of one that writes its own
// JSON. Another type may have a Cmp that only sorts, and looks at one field. ok is false when
// it has neither, when the value sits in an unexported field, which nothing may call, or when
// the method panics: the values are then compared field by field.
func ownAnswer(a, b reflect.Value) (same, ok bool) {
	defer func() {
		if recover() != nil {
			same, ok = false, false
		}
	}()
	if !a.CanInterface() || !b.CanInterface() || a.Kind() == reflect.Interface || a.Kind() == reflect.Pointer && (a.IsNil() || b.IsNil()) {
		return false, false
	}
	if r, ok := ask(a, b, "Equal", reflect.Bool); ok {
		return r.Bool(), true
	}
	if !writesItself(a.Type()) {
		return false, false
	}
	if r, ok := ask(a, b, "Cmp", reflect.Int); ok {
		return r.Int() == 0, true
	}
	return false, false
}

// writesItself reports whether t, or a pointer to it, writes its own JSON.
func writesItself(t reflect.Type) bool {
	p := reflect.PointerTo(t)
	return t.Implements(jsonWriter) || t.Implements(textWriter) || p.Implements(jsonWriter) || p.Implements(textWriter)
}

// ask calls a's method name with b, when it takes one value of a's type and returns one
// result of the kind out. A method that only the pointer has is called on a copy.
func ask(a, b reflect.Value, name string, out reflect.Kind) (reflect.Value, bool) {
	m := a.MethodByName(name)
	if !m.IsValid() && a.Kind() != reflect.Pointer {
		pa, pb := reflect.New(a.Type()), reflect.New(b.Type())
		pa.Elem().Set(a)
		pb.Elem().Set(b)
		return ask(pa, pb, name, out)
	}
	if !m.IsValid() || m.Type().NumIn() != 1 || m.Type().In(0) != a.Type() || m.Type().NumOut() != 1 || m.Type().Out(0).Kind() != out {
		return reflect.Value{}, false
	}
	return m.Call([]reflect.Value{b})[0], true
}
