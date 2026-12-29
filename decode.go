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
	"unicode"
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
	if err := unmarshal(b, v); err != nil {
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
		return slices.ContainsFunc(visible(structOf(t).fields), func(f jsonField) bool {
			return f.Tag.Get(requiredTag) == requiredValue || walkRequired(f.Type, seen)
		})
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
		if unmarshal(b, &items) != nil { // a []byte, as a string
			return ""
		}
		for i, it := range items {
			if p := missing(it, t.Elem(), fmt.Sprintf("%s[%d]", path, i)); p != "" {
				return p
			}
		}
	case reflect.Map:
		var m map[string]json.RawMessage
		if unmarshal(b, &m) != nil {
			return ""
		}
		for k, it := range m {
			if p := missing(it, t.Elem(), path+"["+k+"]"); p != "" {
				return p
			}
		}
	case reflect.Struct:
		var m map[string]json.RawMessage
		if unmarshal(b, &m) != nil {
			return ""
		}
		return missingField(m, t, path)
	}
	return ""
}

// missingField checks the fields encoding/json would write of a struct.
func missingField(m map[string]json.RawMessage, t reflect.Type, path string) string {
	fields := visible(structOf(t).fields)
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

// part is a field of a struct, or of one embedded in it, by where it sits.
type part struct {
	typ   reflect.Type
	place string // ".Card.Token"
	index []int
}

// in is the part's value in v; not valid behind an embedded pointer that is
// nil, of which json writes nothing.
func (p part) in(v reflect.Value) reflect.Value {
	for i, n := range p.index {
		if i > 0 && v.Kind() == reflect.Pointer {
			if v.IsNil() {
				return reflect.Value{}
			}
			v = v.Elem()
		}
		v = v.Field(n)
	}
	return v
}

// jsonField is a part under the name it has in the object.
type jsonField struct {
	reflect.StructField
	part
	name   string
	tagged bool
	odd    bool // its json tag reads differently in different Go versions
	depth  int
	under  []string // the embedded pointers it sits behind, by their place
}

// jsonStruct is what encoding/json makes of a struct type, the one place here
// that knows its rule for fields: the secret walk, its cache and the required
// check all read it (design 4.10).
type jsonStruct struct {
	fields []jsonField // the hidden ones too
	inside []part      // embedded structs whose fields sit in the same object: json never calls their own methods
	odd    bool        // a field is odd, so which field hides which is not certain
}

var jsonStructs sync.Map // reflect.Type: jsonStruct

func structOf(t reflect.Type) jsonStruct {
	if s, ok := jsonStructs.Load(t); ok {
		return s.(jsonStruct)
	}
	var s jsonStruct
	s.fieldsOf(part{typ: t}, 0, nil, nil)
	jsonStructs.Store(t, s)
	return s
}

// written are the fields json writes; every one where that is not certain.
func (s jsonStruct) written() []jsonField {
	if s.odd {
		return s.fields
	}
	return visible(s.fields)
}

// savedField reports whether encoding/json reads and writes a struct field. An
// embedded type that is not exported counts only as a struct, for its fields.
func savedField(f reflect.StructField) bool {
	return (f.IsExported() || f.Anonymous && pointed(f.Type).Kind() == reflect.Struct) && f.Tag.Get("json") != "-"
}

// pointed is what t points to, or t.
func pointed(t reflect.Type) reflect.Type {
	if t.Kind() == reflect.Pointer {
		return t.Elem()
	}
	return t
}

func (s *jsonStruct) fieldsOf(at part, depth int, under []string, around []reflect.Type) {
	around = append(slices.Clip(around), at.typ)
	for i := range at.typ.NumField() {
		f := at.typ.Field(i)
		if !savedField(f) {
			continue
		}
		name, odd := jsonTag(f)
		s.odd = s.odd || odd
		ft := pointed(f.Type)
		here := part{typ: f.Type, place: at.place + "." + f.Name, index: append(slices.Clip(at.index), i)}
		if f.Anonymous && name == "" && ft.Kind() == reflect.Struct { // its fields sit in the same object, whatever methods it has
			if slices.Contains(around, ft) {
				continue
			}
			behind := under
			if f.Type.Kind() == reflect.Pointer {
				behind = append(slices.Clip(under), here.place)
			}
			here.typ = ft
			s.inside = append(s.inside, here)
			s.fieldsOf(here, depth+1, behind, around)
			continue
		}
		s.fields = append(s.fields, jsonField{StructField: f, part: here, name: cmp.Or(name, f.Name), tagged: name != "", odd: odd, depth: depth, under: under})
	}
}

// jsonTag is the name a field's json tag gives it, "" for none. odd is a name
// encoding/json does not accept, or an option it does not have in every Go
// version: what such a tag does is not certain.
func jsonTag(f reflect.StructField) (name string, odd bool) {
	name, opts, _ := strings.Cut(f.Tag.Get("json"), ",")
	for _, r := range name {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) && !strings.ContainsRune("!#$%&()*+-./:;<=>?@[]^_{|}~ ", r) {
			name, odd = "", true
			break
		}
	}
	for _, o := range strings.Split(opts, ",") {
		odd = odd || o != "" && o != "omitempty" && o != "omitzero" && o != "string"
	}
	return name, odd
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
	if t == nil || t.Kind() != reflect.Struct || ownDecoder(t) || writesItself(t, true) {
		return out
	}
	for _, f := range visible(structOf(t).fields) {
		out[f.name] = true
	}
	return out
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
