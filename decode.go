package workflow

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
)

// Every decode inside a run (an input, a signal, a saved result, a child's
// result) is the standard encoding/json decode: a field the type lacks is
// ignored, a field the bytes lack reads as zero. Two things refuse, and stop
// the run as changed: a value the decoder cannot fit, and a missing field
// tagged workflow:"required". Nothing else makes a field required.

// requiredTag marks a field whose zero value must never be acted on.
const (
	requiredTag   = "workflow"
	requiredValue = "required"
)

// decodeSaved reads plain saved bytes into v.
func decodeSaved(b []byte, v any) error {
	if err := json.Unmarshal(b, v); err != nil {
		return err
	}
	return checkRequired(b, reflect.TypeOf(v))
}

// checkRequired reports a required field of t that the JSON lacks.
func checkRequired(b []byte, t reflect.Type) error {
	if t == nil || !hasRequired(t) {
		return nil
	}
	if path := missing(b, t, ""); path != "" {
		return fmt.Errorf("required field %s is missing", path)
	}
	return nil
}

var unmarshalerType = reflect.TypeFor[json.Unmarshaler]()

// ownDecoder reports whether a type decodes itself, so its fields say
// nothing about its JSON.
func ownDecoder(t reflect.Type) bool {
	return t.Implements(unmarshalerType) || reflect.PointerTo(t).Implements(unmarshalerType)
}

var requiredTypes sync.Map // reflect.Type: bool

func hasRequired(t reflect.Type) bool {
	if v, ok := requiredTypes.Load(t); ok {
		return v.(bool)
	}
	has := walkRequired(t, map[reflect.Type]bool{})
	requiredTypes.Store(t, has)
	return has
}

func walkRequired(t reflect.Type, seen map[reflect.Type]bool) bool {
	if seen[t] || t.Kind() != reflect.Pointer && ownDecoder(t) {
		return false
	}
	seen[t] = true
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Array, reflect.Map:
		return walkRequired(t.Elem(), seen)
	case reflect.Struct:
		for i := range t.NumField() {
			f := t.Field(i)
			if savedField(f) && (f.Tag.Get(requiredTag) == requiredValue || walkRequired(f.Type, seen)) {
				return true
			}
		}
	}
	return false
}

// missing walks the JSON beside the type and returns the path of the first
// required field that is not there.
func missing(b []byte, t reflect.Type, path string) string {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if len(b) == 0 || bytes.Equal(b, []byte("null")) || ownDecoder(t) {
		return ""
	}
	switch t.Kind() {
	case reflect.Slice, reflect.Array:
		var items []json.RawMessage
		if json.Unmarshal(b, &items) != nil { // a []byte, as a string
			return ""
		}
		for i, it := range items {
			if p := missing(it, t.Elem(), fmt.Sprintf("%s[%d]", path, i)); p != "" {
				return p
			}
		}
	case reflect.Map:
		var m map[string]json.RawMessage
		if json.Unmarshal(b, &m) != nil {
			return ""
		}
		for k, it := range m {
			if p := missing(it, t.Elem(), path+"["+k+"]"); p != "" {
				return p
			}
		}
	case reflect.Struct:
		var m map[string]json.RawMessage
		if json.Unmarshal(b, &m) != nil {
			return ""
		}
		return missingField(m, t, path, nil)
	}
	return ""
}

func missingField(m map[string]json.RawMessage, t reflect.Type, path string, around []reflect.Type) string {
	around = append(slices.Clip(around), t)
	for i := range t.NumField() {
		f := t.Field(i)
		if !savedField(f) {
			continue
		}
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		ft := f.Type
		for ft.Kind() == reflect.Pointer {
			ft = ft.Elem()
		}
		if f.Anonymous && name == "" && ft.Kind() == reflect.Struct && !ownDecoder(ft) { // its fields sit in the same object
			if slices.Contains(around, ft) || f.Type.Kind() == reflect.Pointer && !hasField(m, ft, around) { // a nil one wrote nothing
				continue
			}
			if p := missingField(m, ft, path, around); p != "" {
				return p
			}
			continue
		}
		if name == "" {
			name = f.Name
		}
		at := strings.TrimPrefix(path+"."+name, ".")
		raw, ok := lookupFold(m, name)
		if !ok {
			if f.Tag.Get(requiredTag) == requiredValue {
				return at
			}
			continue
		}
		if p := missing(raw, f.Type, at); p != "" {
			return p
		}
	}
	return ""
}

// hasField reports whether an object holds any field of an embedded struct.
func hasField(m map[string]json.RawMessage, t reflect.Type, around []reflect.Type) bool {
	around = append(slices.Clip(around), t)
	for i := range t.NumField() {
		f := t.Field(i)
		if !savedField(f) {
			continue
		}
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		ft := f.Type
		for ft.Kind() == reflect.Pointer {
			ft = ft.Elem()
		}
		if f.Anonymous && name == "" && ft.Kind() == reflect.Struct && !ownDecoder(ft) {
			if !slices.Contains(around, ft) && hasField(m, ft, around) {
				return true
			}
			continue
		}
		if name == "" {
			name = f.Name
		}
		if _, ok := lookupFold(m, name); ok {
			return true
		}
	}
	return false
}

// lookupFold finds a key as encoding/json does: exactly, else in any case.
func lookupFold(m map[string]json.RawMessage, name string) (json.RawMessage, bool) {
	if v, ok := m[name]; ok {
		return v, true
	}
	for k, v := range m {
		if strings.EqualFold(k, name) {
			return v, true
		}
	}
	return nil, false
}

// decodeError names what could not be read, who wrote it and who read it.
func decodeError(what, writer, reader string, err error) error {
	if writer == "" {
		writer = "an unknown writer"
	}
	return fmt.Errorf("%w: %s, written by %s, read by %s: %v", ErrDecode, what, writer, reader, err)
}

// writerOf names the version and Go type that built or reads some bytes:
// "ticket v2 (app.TicketState)".
func writerOf[T any](flow string, version int) string {
	return fmt.Sprintf("%s v%d (%s)", flow, version, reflect.TypeFor[T]())
}
