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
		return slices.ContainsFunc(structOf(t).fields, func(f jsonField) bool {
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
		return missingField(m, t, path, nil)
	}
	return ""
}

// missingField checks the fields encoding/json would write of a struct. around
// are the structs whose fields sit in the same object: json never puts one's
// fields inside itself.
func missingField(m map[string]json.RawMessage, t reflect.Type, path string, around []reflect.Type) string {
	around = append(slices.Clip(around), t)
	fields := structOf(t).written
	exact, claimed := map[string]bool{}, map[string]bool{} // claimed: by a field whose name is certain
	for _, f := range fields {
		for _, n := range f.names {
			exact[n] = true
			claimed[n] = claimed[n] || !f.odd
		}
	}
	// find is a field's value. An odd field's is one under a name no certain
	// field has; when only such a name is there, whose it is is not known.
	find := func(f jsonField) (raw json.RawMessage, ok, unsure bool) {
		names := f.names
		if f.odd {
			names = slices.DeleteFunc(slices.Clone(names), func(n string) bool { return claimed[n] })
		}
		if raw, ok = lookupFold(m, names, exact); !ok && f.odd {
			_, unsure = lookupFold(m, f.names, exact)
		}
		return raw, ok, unsure
	}
	set := map[string]bool{} // the embedded pointers that were not nil: something of theirs was written
	for _, f := range fields {
		if _, ok, _ := find(f); ok {
			for _, p := range f.under {
				set[p] = true
			}
		}
	}
	for _, f := range fields {
		at := strings.TrimPrefix(path+"."+f.names[0], ".")
		required := f.Tag.Get(requiredTag) == requiredValue
		raw, ok, unsure := find(f)
		if ok {
			if required && bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
				return at // null reads as zero, which a required field must never be
			}
			if p := missing(raw, f.Type, at); p != "" {
				return p
			}
			continue
		}
		if unsure || slices.ContainsFunc(f.under, func(p string) bool { return !set[p] }) { // or behind a nil pointer
			continue
		}
		if f.loose && (f.spreads(m, exact, around) || f.Anonymous && f.Type.Kind() == reflect.Struct) { // its fields sit in this object
			if ft := pointed(f.Type); ft.Kind() == reflect.Struct {
				if p := missingField(m, ft, path, around); p != "" {
					return p
				}
			}
			continue
		}
		if required {
			return at
		}
	}
	return ""
}

// spreads reports whether the object holds something a loose field put there
// itself: a field of its struct, or a key of its map, which is any key no
// field of the outer struct has.
func (f jsonField) spreads(m map[string]json.RawMessage, exact map[string]bool, around []reflect.Type) bool {
	ft := pointed(f.Type)
	if slices.Contains(around, ft) {
		return false
	}
	around = append(slices.Clip(around), ft)
	if ft.Kind() != reflect.Struct {
		for k := range m {
			if !exact[k] {
				return true
			}
		}
		return false
	}
	return slices.ContainsFunc(structOf(ft).written, func(in jsonField) bool {
		_, ok := lookupFold(m, in.names, nil)
		return ok || in.loose && in.spreads(m, exact, around)
	})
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
	names  []string // the name; under an odd tag, every name a json version could give it
	tagged bool
	odd    bool // its json tag reads differently in different Go versions
	loose  bool // a field of its own in one json version, its fields in the outer object in another
	depth  int
	under  []string // the embedded pointers it sits behind, by their place
}

// jsonStruct is what encoding/json makes of a struct type (design 4.10).
type jsonStruct struct {
	// Every field json could write, hidden ones and copies too, for the secret
	// walk: it never decides which field hides which.
	fields []jsonField
	inside []part // embedded structs whose fields sit in the same object: json never calls their own methods
	// The fields json does write, for the required check.
	written []jsonField
}

var jsonStructs sync.Map // reflect.Type: jsonStruct

func structOf(t reflect.Type) jsonStruct {
	if s, ok := jsonStructs.Load(t); ok {
		return s.(jsonStruct)
	}
	s := jsonStruct{written: writtenBy(t)}
	s.every(part{typ: t}, nil)
	jsonStructs.Store(t, s)
	return s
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

// every collects each field below a struct type, on every path. A type is not
// entered inside itself: json took its fields at the depth above.
func (s *jsonStruct) every(at part, around []reflect.Type) {
	around = append(slices.Clip(around), at.typ)
	for i := range at.typ.NumField() {
		f := at.typ.Field(i)
		if !savedField(f) {
			continue
		}
		tag, ft := jsonTag(f), pointed(f.Type)
		here := part{typ: f.Type, place: at.place + "." + f.Name, index: append(slices.Clip(at.index), i)}
		if !f.Anonymous || tag.name != "" || ft.Kind() != reflect.Struct {
			s.fields = append(s.fields, jsonField{StructField: f, part: here, odd: tag.odd})
			continue
		}
		here.typ = ft
		s.inside = append(s.inside, here)
		if !slices.Contains(around, ft) {
			s.every(here, around)
		}
	}
}

// writtenBy is encoding/json's own walk: breadth first, each embedded type
// once, at the least depth it is reached. The fields of one reached twice at
// that depth are there twice, so they hide each other; what it embeds is not.
func writtenBy(t reflect.Type) []jsonField {
	type level struct {
		typ    reflect.Type
		place  string
		under  []string
		copies int
	}
	var all []jsonField
	seen := map[reflect.Type]bool{t: true}
	for depth, now := 0, []*level{{typ: t, copies: 1}}; len(now) > 0; depth++ {
		next := map[reflect.Type]*level{}
		var order []*level
		for _, at := range now {
			for i := range at.typ.NumField() {
				f := at.typ.Field(i)
				if !savedField(f) {
					continue
				}
				tag, ft := jsonTag(f), pointed(f.Type)
				if f.Anonymous && tag.name == "" && !tag.oddName && ft.Kind() == reflect.Struct { // its fields sit in the same object, whatever methods it has
					if in := next[ft]; in != nil {
						in.copies++
					} else if !seen[ft] {
						in = &level{typ: ft, place: at.place + "." + f.Name, under: at.under, copies: 1}
						if f.Type.Kind() == reflect.Pointer {
							in.under = append(slices.Clip(at.under), in.place)
						}
						next[ft], order = in, append(order, in)
					}
					continue
				}
				if at.copies > 1 && tag.oddName { // none of the copies is written, and it hides nothing
					continue
				}
				loose := tag.embed || f.Anonymous && tag.oddName && ft.Kind() == reflect.Struct
				x := jsonField{StructField: f, names: tag.names(f.Name), tagged: tag.name != "", odd: tag.oddName, loose: loose, depth: depth, under: at.under}
				for range min(at.copies, 2) {
					all = append(all, x)
				}
			}
		}
		for ft := range next {
			seen[ft] = true
		}
		now = order
	}
	return visible(all)
}

// fieldTag is a field's json tag.
type fieldTag struct {
	name    string // the name every json version gives it, "" for none
	raw     string // the name as it is written
	odd     bool   // a name encoding/json does not accept, or an option it does not have in every Go version: what such a tag does is not certain
	oddName bool
	embed   bool // Go 1.27's option to put a field's own fields in the outer object
}

func jsonTag(f reflect.StructField) (t fieldTag) {
	var opts string
	t.raw, opts, _ = strings.Cut(f.Tag.Get("json"), ",")
	t.name = t.raw
	for _, r := range t.raw {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) && !strings.ContainsRune("!#$%&()*+-./:;<=>?@[]^_{|}~ ", r) {
			t.name, t.odd, t.oddName = "", true, true
			break
		}
	}
	for _, o := range strings.Split(opts, ",") {
		t.odd = t.odd || o != "" && o != "omitempty" && o != "omitzero" && o != "string"
		t.embed = t.embed || o == "embed" && t.raw == ""
	}
	return t
}

// names are the names a json version could give the field: the first is the one
// a message shows.
func (t fieldTag) names(field string) []string {
	if !t.oddName {
		return []string{cmp.Or(t.name, field)}
	}
	out := []string{field, string([]rune(t.raw))} // bad UTF-8 is written as U+FFFD
	if i := strings.IndexAny(t.raw, "\\'\"`"); i > 0 {
		out = append(out, string([]rune(t.raw[:i])))
	}
	return out
}

// visible are the fields encoding/json uses where several share a name: the
// least deep one, then the one named by a tag, and none when two are left. A
// field whose name is not certain hides nothing and stays.
func visible(all []jsonField) []jsonField {
	var out []jsonField
	for i, f := range all {
		hidden := false
		for j, o := range all {
			if i == j || f.odd || o.odd || o.names[0] != f.names[0] || o.depth > f.depth {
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
func lookupFold(m map[string]json.RawMessage, names []string, exact map[string]bool) (json.RawMessage, bool) {
	for _, name := range names {
		if v, ok := m[name]; ok {
			return v, true
		}
	}
	for k, v := range m {
		if !exact[k] && slices.ContainsFunc(names, func(name string) bool { return strings.EqualFold(k, name) }) {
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
	for _, f := range structOf(t).written {
		for _, n := range f.names {
			out[n] = true
		}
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
