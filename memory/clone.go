package memory

import "reflect"

// clone returns a copy of v that shares no map, slice or pointer with it. It
// is the one rule of this package's edge: what comes in is cloned before it is
// kept, and what goes out is cloned before it is returned, so no caller ever
// holds memory the store reads or writes (design 6.2: the backend stores a
// run's fields and never changes them). It walks the exported fields, so a
// field added to a type is copied without a line here. An interface value, an
// unexported field and a pointer to a value with no exported field (a
// *time.Location, whose identity counts) are shared: they never change.
func clone[T any](v T) T {
	unshare(reflect.ValueOf(&v).Elem())
	return v
}

// unshare gives v, which can be set, its own copy of all it points at.
func unshare(v reflect.Value) {
	switch v.Kind() {
	case reflect.Pointer:
		if !v.IsNil() && !opaque(v.Type().Elem()) {
			n := reflect.New(v.Type().Elem())
			n.Elem().Set(v.Elem())
			unshare(n.Elem())
			v.Set(n)
		}
	case reflect.Slice:
		if !v.IsNil() {
			n := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
			reflect.Copy(n, v)
			if points(v.Type().Elem()) {
				for i := range n.Len() {
					unshare(n.Index(i))
				}
			}
			v.Set(n)
		}
	case reflect.Map:
		if !v.IsNil() {
			n := reflect.MakeMapWithSize(v.Type(), v.Len())
			for it := v.MapRange(); it.Next(); {
				e := reflect.New(v.Type().Elem()).Elem()
				e.Set(it.Value())
				unshare(e)
				n.SetMapIndex(it.Key(), e)
			}
			v.Set(n)
		}
	case reflect.Struct:
		for i := range v.NumField() {
			if f := v.Field(i); f.CanSet() {
				unshare(f)
			}
		}
	}
}

// opaque reports whether t is a struct with no exported field.
func opaque(t reflect.Type) bool {
	if t.Kind() != reflect.Struct {
		return false
	}
	for i := range t.NumField() {
		if t.Field(i).IsExported() {
			return false
		}
	}
	return true
}

// points reports whether a value of type t may hold a map, slice or pointer.
func points(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Map, reflect.Struct:
		return true
	}
	return false
}
