package workflow

import (
	"bytes"
	"cmp"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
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
	if path := missingRequired(b, t, ""); path != "" {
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

// missingRequired walks the JSON beside the type and returns the path of the first
// required field that is not there.
func missingRequired(b []byte, t reflect.Type, path string) string {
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
			if p := missingRequired(it, t.Elem(), fmt.Sprintf("%s[%d]", path, i)); p != "" {
				return p
			}
		}
	case reflect.Map:
		var m map[string]json.RawMessage
		if unmarshal(b, &m) != nil {
			return ""
		}
		for k, it := range m {
			if p := missingRequired(it, t.Elem(), path+"["+k+"]"); p != "" {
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
	found, shared := valuesOf(m, fields)
	set := map[string]bool{} // the embedded pointers that were not nil: something of theirs was written
	for i, f := range fields {
		if len(found[i]) > 0 {
			for _, p := range f.under {
				set[p] = true
			}
		}
	}
	for i, f := range fields {
		at := strings.TrimPrefix(path+"."+f.name, ".")
		required := f.Tag.Get(requiredTag) == requiredValue
		values := slices.DeleteFunc(slices.Clone(found[i]), f.zero)
		if len(values) == 0 {
			if shared[i] && (required || hasRequired(f.Type)) {
				return at
			}
			nilAbove := slices.ContainsFunc(f.under, func(p string) bool { return !set[p] })
			if required && !nilAbove {
				return at
			}
			continue
		}
		first := ""
		for i, raw := range values {
			p := missingRequired(raw, f.Type, at)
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

// zero reports a value json reads as nothing, which leaves the field zero: a
// null, also in quotes where the option string takes the quotes off.
func (f jsonField) zero(raw json.RawMessage) bool {
	raw = bytes.TrimSpace(raw)
	if bytes.Equal(raw, []byte("null")) {
		return true
	}
	_, opts, _ := strings.Cut(f.Tag.Get("json"), ",")
	if !slices.Contains(strings.Split(opts, ","), "string") || !bytes.Equal(raw, []byte(`"null"`)) {
		return false
	}
	switch k := derefType(f.Type).Kind(); k {
	case reflect.Bool, reflect.String:
		return true
	default:
		return k >= reflect.Int && k <= reflect.Float64
	}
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
			return fmt.Errorf("%w: %s has a workflow:\"required\" field (%s), and the json tag of its field %s means different things to different Go versions, so the required field cannot be checked: %s",
				ErrMisuse, t, requiredIn(t, map[reflect.Type]bool{}), s.unsure, s.advice)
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

// valueIn is the part's value in v; not valid behind an embedded pointer that is
// nil, of which json writes nothing.
func (p part) valueIn(v reflect.Value) reflect.Value {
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
	advice  string // what to do about it
}

var jsonStructs sync.Map // reflect.Type: jsonStruct

func structOf(t reflect.Type) jsonStruct {
	if s, ok := jsonStructs.Load(t); ok {
		return s.(jsonStruct)
	}
	s := jsonStruct{written: writtenBy(t)}
	s.collectFields(part{typ: t}, nil)
	jsonStructs.Store(t, s)
	return s
}

// savedField reports whether encoding/json reads and writes a struct field. An
// embedded type that is not exported counts only as a struct, for its fields.
func savedField(f reflect.StructField) bool {
	return (f.IsExported() || f.Anonymous && derefType(f.Type).Kind() == reflect.Struct) && f.Tag.Get("json") != "-"
}

// derefType is what t points to, or t.
func derefType(t reflect.Type) reflect.Type {
	if t.Kind() == reflect.Pointer {
		return t.Elem()
	}
	return t
}

// collectFields collects each field below a struct type, on every path. A type is not
// entered inside itself: json took its fields at the depth above.
func (s *jsonStruct) collectFields(at part, around []reflect.Type) {
	around = append(slices.Clip(around), at.typ)
	for i := range at.typ.NumField() {
		f := at.typ.Field(i)
		if !savedField(f) {
			continue
		}
		tag, ft := jsonTag(f), derefType(f.Type)
		here := part{typ: f.Type, place: at.place + "." + f.Name, index: append(slices.Clip(at.index), i)}
		if drop := isDroppedField(f); s.unsure == "" && (!tag.plain || drop) {
			s.unsure = strings.TrimPrefix(here.place, ".")
			s.advice = "give it a json name of letters and digits, or none, and no option but omitempty, omitzero and string"
			if drop {
				s.advice = "it embeds an unexported type with methods json calls, so take its json name away, or make it a named field"
			}
		}
		if !f.Anonymous || tag.name != "" || ft.Kind() != reflect.Struct {
			s.fields = append(s.fields, jsonField{StructField: f, part: here, odd: tag.odd})
			continue
		}
		here.typ = ft
		s.inside = append(s.inside, here)
		if !slices.Contains(around, ft) {
			s.collectFields(here, around)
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
				tag, ft := jsonTag(f), derefType(f.Type)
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
				x := jsonField{
					StructField: f,
					part:        part{typ: f.Type, place: at.place + "." + f.Name},
					name:        cmp.Or(tag.name, f.Name),
					tagged:      tag.name != "",
					depth:       depth,
					under:       at.under,
				}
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
	return visibleFields(all)
}

// fieldTag is a field's json tag.
type fieldTag struct {
	name string // the name it gives, "" for none and for one encoding/json does not accept
	odd  bool   // a name encoding/json does not accept, or an option it does not have in every Go version: what such a tag does is not certain
	// plain is a tag every supported Go version reads alike (design 4.9). A
	// list of what is known, so an option of a later Go is not plain.
	plain bool
}

// lastPlain ends the Latin, Greek and Cyrillic letters: json accepts the same
// ones up to here in every supported Go, whose Unicode tables differ above.
const lastPlain = '\u052F'

func jsonTag(f reflect.StructField) (t fieldTag) {
	name, opts, _ := strings.Cut(f.Tag.Get("json"), ",")
	t.name, t.plain = name, true
	for _, r := range name {
		t.plain = t.plain && r <= lastPlain
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) && !strings.ContainsRune("!#$%&()*+-./:;<=>?@[]^_{|}~ ", r) {
			t = fieldTag{odd: true}
			break
		}
	}
	for _, o := range strings.Split(opts, ",") {
		t.odd = t.odd || o != "" && o != "omitempty" && o != "omitzero" && o != "string"
	}
	t.plain = t.plain && !t.odd
	return t
}

// isDroppedField reports a field that Go 1.27 leaves out whole and an older Go
// writes: an embedded struct of an unexported type, under a json name, with a
// method json would call.
func isDroppedField(f reflect.StructField) bool {
	t := derefType(f.Type)
	if f.IsExported() || !f.Anonymous || t.Kind() != reflect.Struct || jsonTag(f).name == "" {
		return false
	}
	p := reflect.PointerTo(t)
	for _, m := range []reflect.Type{jsonMarshaler, textMarshaler, textAppender, unmarshalerType, textUnmarshaler} {
		if p.Implements(m) {
			return true
		}
	}
	_, opts, _ := strings.Cut(f.Tag.Get("json"), ",")
	if slices.Contains(strings.Split(opts, ","), "omitzero") && p.Implements(zeroer) {
		return true
	}
	to, hasTo := p.MethodByName("MarshalJSONTo")
	from, hasFrom := p.MethodByName("UnmarshalJSONFrom")
	return hasTo && isStreamMethod(to) || hasFrom && isStreamMethod(from)
}

// isStreamMethod reports a method of Go 1.27's MarshalerTo or UnmarshalerFrom, whose
// argument types the older Go versions do not have.
func isStreamMethod(m reflect.Method) bool {
	t := m.Type // its first argument is the receiver
	return t.NumIn() == 2 && t.In(1).Kind() == reflect.Pointer && t.In(1).Elem().PkgPath() == "encoding/json/jsontext" &&
		t.NumOut() == 1 && t.Out(0) == reflect.TypeFor[error]()
}

var (
	textUnmarshaler = reflect.TypeFor[encoding.TextUnmarshaler]()
	textAppender    = reflect.TypeFor[interface{ AppendText([]byte) ([]byte, error) }]()
	zeroer          = reflect.TypeFor[interface{ IsZero() bool }]()
)

// visibleFields are the fields encoding/json uses where several share a name: the
// least deep one, then the one named by a tag, and none when two are left.
func visibleFields(all []jsonField) []jsonField {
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

// valuesOf gives each field its values as encoding/json does: a key goes to the
// field of its exact name, else to the one it matches in another case, in a
// fixed order. A key that matches two fields, neither exactly, goes to neither,
// since the Go versions do not agree on whose it is: shared tells of them.
func valuesOf(m map[string]json.RawMessage, fields []jsonField) (found [][]json.RawMessage, shared []bool) {
	found, shared = make([][]json.RawMessage, len(fields)), make([]bool, len(fields))
	at := map[string]int{}
	for i, f := range fields {
		at[f.name] = i
		if raw, ok := m[f.name]; ok {
			found[i] = append(found[i], raw)
		}
	}
	for _, k := range slices.Sorted(maps.Keys(m)) {
		if _, exact := at[k]; exact {
			continue
		}
		var match []int
		for i, f := range fields {
			if strings.EqualFold(k, f.name) {
				match = append(match, i)
			}
		}
		if len(match) == 1 {
			found[match[0]] = append(found[match[0]], m[k])
			continue
		}
		for _, i := range match {
			shared[i] = true
		}
	}
	return found, shared
}

type requiredError struct{ path string }

func (e requiredError) Error() string { return "required field " + e.path + " is missing" }

// fieldNames are the names a struct type gives its object; none for another
// type, or one that encodes itself. They come from the type, so a message may
// show them.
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
		raw, _, _ := strings.Cut(f.Tag.Get("json"), ",") // the name of an odd tag, which some Go versions write
		out[raw] = raw != "" || out[raw]
	}
	return out
}

// undecoded is a decoder's failure inside an error that will be saved. Its text
// may quote the value, and its cause says nothing about the call, so it is not
// unwrapped.
type undecoded struct{ err error }

func (e undecoded) Error() string { return e.err.Error() }

// withoutValue is what a saved error says of the failure: the types, never the
// value.
func (e undecoded) withoutValue() string {
	var mismatch *json.UnmarshalTypeError
	var syntax *json.SyntaxError
	var missing requiredError
	switch {
	case errors.As(e.err, &unopened{}):
		return "the payload does not open: it is another run's, or it was changed"
	case errors.As(e.err, &mismatch):
		kind, _, _ := strings.Cut(mismatch.Value, " ") // "number 300": the rest is the value
		in := ""
		if mismatch.Struct != "" { // the type's name; the path to the field may hold a map's key
			in = " in " + mismatch.Struct
		}
		return fmt.Sprintf("a JSON %s does not fit %s%s", kind, mismatch.Type, in)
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

// changedBy is ErrChanged with why, whose text says "workflow: " once: a
// decode error inside starts with the same prefix.
func changedBy(why error) error {
	text := strings.Replace(why.Error(), ErrDecode.Error(), strings.TrimPrefix(ErrDecode.Error(), "workflow: "), 1)
	return changed{text: ErrChanged.Error() + ": " + text, why: why}
}

type changed struct {
	text string
	why  error
}

func (e changed) Error() string   { return e.text }
func (e changed) Unwrap() []error { return []error{ErrChanged, e.why} }

// writerOf names the version and Go type that built or reads some bytes:
// "ticket v2 (app.TicketState)".
func writerOf[T any](flow string, version int) string {
	return fmt.Sprintf("%s v%d (%s)", flow, version, reflect.TypeFor[T]())
}
