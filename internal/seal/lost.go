package seal

import (
	"fmt"
	"reflect"
)

// Lost compares a call's live result with its decoded copy, and names the
// first field that is not the same ("Items[2].note"; "" is the value itself).
// A type with an Equal method decides for itself, so a time.Time that only
// lost its monotonic reading is the same.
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
	if same, ok := equalMethod(a, b); ok {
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
		if a.Kind() == reflect.Slice && a.IsNil() != b.IsNil() || a.Len() != b.Len() {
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
		if a.IsNil() != b.IsNil() || a.Len() != b.Len() {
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

// equalMethod asks a type's own Equal(T) bool. ok is false when it has none,
// when the value sits in an unexported field, which nothing may call, or when
// it panics: the values are then compared field by field.
func equalMethod(a, b reflect.Value) (same, ok bool) {
	defer func() {
		if recover() != nil {
			same, ok = false, false
		}
	}()
	if !a.CanInterface() || !b.CanInterface() || a.Kind() == reflect.Interface || a.Kind() == reflect.Pointer && (a.IsNil() || b.IsNil()) {
		return false, false
	}
	m := a.MethodByName("Equal")
	if !m.IsValid() || m.Type().NumIn() != 1 || m.Type().In(0) != a.Type() || m.Type().NumOut() != 1 || m.Type().Out(0).Kind() != reflect.Bool {
		return false, false
	}
	return m.Call([]reflect.Value{b})[0].Bool(), true
}
