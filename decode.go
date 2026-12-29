package workflow

import (
	"bytes"
	"cmp"
	"encoding"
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
	if err := plainTags(t); err != nil { // refused before any work (Define, Do, Run): never guessed at here
		return err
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
	has := requiredIn(t, map[reflect.Type]bool{}) != ""
	requiredTypes.Store(t, has)
	return has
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

// missingField checks the fields encoding/json would write of a struct, whose
// tags are plain (plainTags).
func missingField(m map[string]json.RawMessage, t reflect.Type, path string) string {
	fields := structOf(t).written
	exact := map[string]bool{}
	for _, f := range fields {
		exact[f.name] = true
	}
	set := map[string]bool{} // the embedded pointers that were not nil: something of theirs was written
	for _, f := range fields {
		if len(lookupFold(m, f.name, exact)) > 0 {
			for _, p := range f.under {
				set[p] = true
			}
		}
	}
	for _, f := range fields {
		at := strings.TrimPrefix(path+"."+f.name, ".")
		required := f.Tag.Get(requiredTag) == requiredValue
		found := lookupFold(m, f.name, exact)
		values := slices.DeleteFunc(slices.Clone(found), func(raw json.RawMessage) bool {
			return bytes.Equal(bytes.TrimSpace(raw), []byte("null")) // reads as zero, which a required field must never be
		})
		if len(values) == 0 {
			nilAbove := slices.ContainsFunc(f.under, func(p string) bool { return !set[p] })
			if required && !nilAbove {
				return at
			}
			continue
		}
		first := ""
		for i, raw := range values {
			p := missing(raw, f.Type, at)
			if p == "" {
				first = ""
				break
			}
			if i == 0 {
				first = p
			}
		}
		if first != "" {
			return first
		}
	}
	return ""
}

// plainTags refuses a type whose required fields cannot be checked: a json tag
// the Go versions read differently sits in the same JSON object as a required
// field, or in one above it, so nobody can say under which key a field is
// written (design 4.9). It looks at the type alone, through everything a
// decode reaches.
func plainTags(t reflect.Type) error {
	if v, ok := tagVerdicts.Load(t); ok {
		err, _ := v.(verdictOf)
		return err.error
	}
	err := walkTags(t, map[reflect.Type]bool{})
	tagVerdicts.Store(t, verdictOf{err})
	return err
}

var tagVerdicts sync.Map // reflect.Type: verdictOf

type verdictOf struct{ error }

func walkTags(t reflect.Type, seen map[reflect.Type]bool) error {
	if seen[t] || t.Kind() != reflect.Pointer && ownDecoder(t) {
		return nil
	}
	seen[t] = true
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Array, reflect.Map:
		return walkTags(t.Elem(), seen)
	case reflect.Struct:
		s := structOf(t)
		if s.unsure != "" && hasRequired(t) {
			return fmt.Errorf("%w: %s has a workflow:\"required\" field (%s), and the json tag of its field %s means different things to different Go versions, so the required field cannot be checked: give %s a plain json name of letters and digits, or none",
				ErrMisuse, t, requiredIn(t, map[reflect.Type]bool{}), s.unsure, s.unsure)
		}
		for _, f := range s.fields {
			if err := walkTags(f.Type, seen); err != nil {
				return err
			}
		}
	}
	return nil
}

// requiredIn is the way to the first required field below t.
func requiredIn(t reflect.Type, seen map[reflect.Type]bool) string {
	if seen[t] || t.Kind() != reflect.Pointer && ownDecoder(t) {
		return ""
	}
	seen[t] = true
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Array, reflect.Map:
		return requiredIn(t.Elem(), seen)
	case reflect.Struct:
		for _, f := range structOf(t).fields {
			at := strings.TrimPrefix(f.place, ".")
			if f.Tag.Get(requiredTag) == requiredValue {
				return at
			}
			if in := requiredIn(f.Type, seen); in != "" {
				return at + "." + in
			}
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

// jsonStruct is what encoding/json makes of a struct type (design 4.10).
type jsonStruct struct {
	// Every field json could write, hidden ones and copies too, for the secret
	// walk: it never decides which field hides which.
	fields []jsonField
	inside []part // embedded structs whose fields sit in the same object: json never calls their own methods
	// The fields json does write, for the required check, which runs only when
	// every tag of the object is plain; unsure is the first field whose is not.
	written []jsonField
	unsure  string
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
		if s.unsure == "" && (tag.unsure || dropped(f)) {
			s.unsure = strings.TrimPrefix(here.place, ".")
		}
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
				if f.Anonymous && tag.name == "" && ft.Kind() == reflect.Struct { // its fields sit in the same object, whatever methods it has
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
				x := jsonField{StructField: f, part: part{typ: f.Type, place: at.place + "." + f.Name}, name: cmp.Or(tag.name, f.Name), tagged: tag.name != "", depth: depth, under: at.under}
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
	name string // the name it gives, "" for none and for one encoding/json does not accept
	odd  bool   // a name encoding/json does not accept, or an option it does not have in every Go version: what such a tag does is not certain
	// unsure is an odd tag that changes the key the field is written under, or
	// puts its fields in the outer object: the name, or Go 1.27's option embed.
	unsure bool
}

func jsonTag(f reflect.StructField) (t fieldTag) {
	name, opts, _ := strings.Cut(f.Tag.Get("json"), ",")
	t.name = name
	for _, r := range name {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) && !strings.ContainsRune("!#$%&()*+-./:;<=>?@[]^_{|}~ ", r) {
			t = fieldTag{odd: true, unsure: true}
			break
		}
	}
	for _, o := range strings.Split(opts, ",") {
		t.odd = t.odd || o != "" && o != "omitempty" && o != "omitzero" && o != "string"
		t.unsure = t.unsure || strings.HasPrefix(o, "embed") || strings.ContainsAny(o, "\\'\"`")
	}
	return t
}

// dropped reports a field that Go 1.27 leaves out whole and an older Go
// writes: an embedded struct of an unexported type, under a json name, with a
// method json would call.
func dropped(f reflect.StructField) bool {
	t := pointed(f.Type)
	if f.IsExported() || !f.Anonymous || t.Kind() != reflect.Struct || jsonTag(f).name == "" {
		return false
	}
	p := reflect.PointerTo(t)
	for _, m := range []reflect.Type{jsonMarshaler, textMarshaler, unmarshalerType, textUnmarshaler, zeroer} {
		if p.Implements(m) {
			return true
		}
	}
	// Methods the older Go versions have no interface for.
	_, text := p.MethodByName("AppendText")
	_, to := p.MethodByName("MarshalJSONTo")
	_, from := p.MethodByName("UnmarshalJSONFrom")
	return text || to || from
}

var (
	textUnmarshaler = reflect.TypeFor[encoding.TextUnmarshaler]()
	zeroer          = reflect.TypeFor[interface{ IsZero() bool }]()
)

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

// lookupFold finds a field's values as encoding/json does: under its exact name
// first, then under any other case of it that is not another field's exact name,
// in a fixed order.
func lookupFold(m map[string]json.RawMessage, name string, exact map[string]bool) []json.RawMessage {
	var out []json.RawMessage
	if v, ok := m[name]; ok {
		out = append(out, v)
	}
	var others []string
	for k := range m {
		if k != name && !exact[k] && strings.EqualFold(k, name) {
			others = append(others, k)
		}
	}
	slices.Sort(others)
	for _, k := range others {
		out = append(out, m[k])
	}
	return out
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
