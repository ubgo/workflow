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
	return differ(reflect.ValueOf(live), reflect.ValueOf(saved), "", 0)
}

// maxDepth is above what encoding/json reads, 10,000 levels of a pointer and
// its struct: only a value that holds itself, which its own decoder made,
// goes deeper.
const maxDepth = 20_001

func differ(a, b reflect.Value, at string, depth int) (string, bool) {
	if depth > maxDepth {
		return "", false
	}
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
		return differ(a.Elem(), b.Elem(), at, depth+1)
	case reflect.Struct:
		for i := range a.NumField() {
			name := a.Type().Field(i).Name
			if at != "" {
				name = at + "." + name
			}
			if f, lost := differ(a.Field(i), b.Field(i), name, depth+1); lost {
				return f, true
			}
		}
		return "", false
	case reflect.Slice, reflect.Array:
		if a.Kind() == reflect.Slice && a.IsNil() != b.IsNil() || a.Len() != b.Len() {
			return at, true
		}
		for i := range a.Len() {
			if f, lost := differ(a.Index(i), b.Index(i), fmt.Sprintf("%s[%d]", at, i), depth+1); lost {
				return f, true
			}
		}
		return "", false
	case reflect.Map:
		if a.IsNil() != b.IsNil() || a.Len() != b.Len() {
			return at, true
		}
		for it := a.MapRange(); it.Next(); {
			in := fmt.Sprintf("%s[%v]", at, it.Key())
			other := b.MapIndex(it.Key())
			if !other.IsValid() {
				return in, true
			}
			if f, lost := differ(it.Value(), other, in, depth+1); lost {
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
