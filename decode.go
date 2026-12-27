package workflow

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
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
		return requiredError{path}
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
		return missingField(m, t, path)
	}
	return ""
}

// missingField checks the fields encoding/json would write of a struct.
func missingField(m map[string]json.RawMessage, t reflect.Type, path string) string {
	fields := visible(fieldsOf(t, "", 0, nil, nil))
	exact := map[string]bool{}
	for _, f := range fields {
		exact[f.name] = true
	}
	set := map[string]bool{} // the embedded pointers that were not nil: something of theirs was written
	for _, f := range fields {
		if _, ok := lookupFold(m, f.name, exact); ok {
			for _, p := range f.under {
				set[p] = true
			}
		}
	}
	for _, f := range fields {
		at := strings.TrimPrefix(path+"."+f.name, ".")
		raw, ok := lookupFold(m, f.name, exact)
		if ok && f.Tag.Get(requiredTag) == requiredValue && bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return at // null reads as zero, which a required field must never be
		}
		if !ok {
			nilAbove := slices.ContainsFunc(f.under, func(p string) bool { return !set[p] })
			if f.Tag.Get(requiredTag) == requiredValue && !nilAbove {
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

// jsonField is a field of a struct, or of one embedded in it, under the name
// it has in the object.
type jsonField struct {
	reflect.StructField
	name   string
	tagged bool
	depth  int
	under  []string // the embedded pointers it sits behind, by their place
}

func fieldsOf(t reflect.Type, place string, depth int, under []string, around []reflect.Type) []jsonField {
	var out []jsonField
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
			if slices.Contains(around, ft) {
				continue
			}
			here, behind := place+"."+f.Name, under
			if f.Type.Kind() == reflect.Pointer {
				behind = append(slices.Clip(under), here)
			}
			out = append(out, fieldsOf(ft, here, depth+1, behind, around)...)
			continue
		}
		out = append(out, jsonField{f, cmp.Or(name, f.Name), name != "", depth, under})
	}
	return out
}

// visible are the fields encoding/json uses where several share a name: the
// least deep one, then the one named by a tag, and none when two are left.
func visible(all []jsonField) []jsonField {
	var out []jsonField
	for i, f := range all {
		hidden := false
		for j, o := range all {
			if i == j || o.name != f.name || o.depth > f.depth {
				continue
			}
			hidden = hidden || o.depth < f.depth || o.tagged || !f.tagged
		}
		if !hidden {
			out = append(out, f)
		}
	}
	return out
}

// lookupFold finds a key as encoding/json does: exactly, else in any case, but
// never one that is another field's exact name.
func lookupFold(m map[string]json.RawMessage, name string, exact map[string]bool) (json.RawMessage, bool) {
	if v, ok := m[name]; ok {
		return v, true
	}
	for k, v := range m {
		if !exact[k] && strings.EqualFold(k, name) {
			return v, true
		}
	}
	return nil, false
}

type requiredError struct{ path string }

func (e requiredError) Error() string { return "required field " + e.path + " is missing" }

// fieldNames are the names a struct type gives its object; none for another
// type, or one that encodes itself.
func fieldNames(t reflect.Type) map[string]bool {
	out := map[string]bool{}
	for t != nil && t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t == nil || t.Kind() != reflect.Struct || ownDecoder(t) || ownEncoder(t) {
		return out
	}
	for _, f := range visible(fieldsOf(t, "", 0, nil, nil)) {
		out[f.name] = true
	}
	return out
}

func ownEncoder(t reflect.Type) bool {
	m := reflect.TypeFor[json.Marshaler]()
	return t.Implements(m) || reflect.PointerTo(t).Implements(m)
}

// undecoded is a decoder's failure inside an error that will be saved. Its text
// may quote the value, and its cause says nothing about the call, so it is not
// unwrapped.
type undecoded struct{ err error }

func (e undecoded) Error() string { return e.err.Error() }

// discreet is what may be said of the failure in plain where payloads are
// encrypted: the types, never the value.
func (e undecoded) discreet() string {
	var mismatch *json.UnmarshalTypeError
	var syntax *json.SyntaxError
	var missing requiredError
	switch {
	case errors.As(e.err, &unopened{}):
		return "the payload does not open: it is another run's, or it was changed"
	case errors.As(e.err, &mismatch):
		kind, _, _ := strings.Cut(mismatch.Value, " ") // "number 300": the rest is the value
		return fmt.Sprintf("a JSON %s does not fit %s", kind, mismatch.Type)
	case errors.As(e.err, &syntax):
		return "it is not JSON"
	case errors.As(e.err, &missing):
		path, _, _ := strings.Cut(missing.path, "[") // what follows may be a map's key
		return "a required field is missing at " + strconv.Quote(path)
	}
	return "it does not fit the type"
}

// decodeError names what could not be read, who wrote it and who read it.
func decodeError(what, writer, reader string, err error) error {
	if writer == "" {
		writer = "an unknown writer"
	}
	return fmt.Errorf("%w: %s, written by %s, read by %s: %w", ErrDecode, what, writer, reader, undecoded{err})
}

// writerOf names the version and Go type that built or reads some bytes:
// "ticket v2 (app.TicketState)".
func writerOf[T any](flow string, version int) string {
	return fmt.Sprintf("%s v%d (%s)", flow, version, reflect.TypeFor[T]())
}
