package workflowvet

import (
	"encoding/json"
	"errors"
	"fmt"
	"go/types"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
)

// SnapshotFile is the name of a package's snapshot of its payload types, as
// the last release had them.
const SnapshotFile = "workflow.types.json"

// shape is a type as encoding/json writes and reads it.
type shape struct {
	Kind   string           `json:"kind"`           // bool, string, int64, float64, any, bytes, list, array, map, object, or a type that encodes itself
	Elem   *shape           `json:"elem,omitempty"` // list, array, map
	Len    int64            `json:"len,omitempty"`  // array
	Key    string           `json:"key,omitempty"`  // map
	Fields map[string]field `json:"fields,omitempty"`
	// Pointer: its unset value is written as null, not as its type's zero.
	Pointer bool `json:"pointer,omitempty"`
}

type field struct {
	Type     *shape `json:"type"`
	OmitZero bool   `json:"omitZero,omitempty"` // its tag leaves its zero out of the bytes
	Required bool   `json:"required,omitempty"`
	Under    bool   `json:"under,omitempty"`  // it sits behind an embedded pointer, which writes nothing when nil
	Quoted   bool   `json:"quoted,omitempty"` // the tag's string option: a number or a bool inside a string
}

// shapeOf describes a type. A type inside itself is named by how
// many types up it began, which no Go name changes.
func shapeOf(t types.Type, open []types.Type) *shape {
	t = types.Unalias(t)
	if p, ok := t.(*types.Pointer); ok {
		s := shapeOf(p.Elem(), open)
		s.Pointer = true
		return s
	}
	if n, ok := t.(*types.Named); ok {
		if ownJSON(n) || n.Obj().Pkg() != nil && n.Obj().Pkg().Path() == "encoding/json" && n.Obj().Name() == "Number" { // a string in Go, a number in the bytes
			return &shape{Kind: types.TypeString(n, nil)}
		}
		if i := slices.IndexFunc(open, func(o types.Type) bool { return types.Identical(o, t) }); i >= 0 {
			return &shape{Kind: fmt.Sprintf("again %d", len(open)-i)}
		}
		open = append(slices.Clone(open), t)
	}
	switch x := t.Underlying().(type) {
	case *types.Basic:
		return &shape{Kind: x.Name()}
	case *types.Slice:
		if b, ok := x.Elem().Underlying().(*types.Basic); ok && b.Kind() == types.Uint8 {
			return &shape{Kind: "bytes"}
		}
		return &shape{Kind: "list", Elem: shapeOf(x.Elem(), open)}
	case *types.Array:
		return &shape{Kind: "array", Len: x.Len(), Elem: shapeOf(x.Elem(), open)}
	case *types.Map:
		return &shape{Kind: "map", Key: shapeOf(x.Key(), open).Kind, Elem: shapeOf(x.Elem(), open)}
	case *types.Struct:
		s := &shape{Kind: "object", Fields: map[string]field{}}
		found := map[string][]candidate{}
		addFields(found, x, open, 0, false)
		for name, list := range found {
			if f := visible(list); f != nil {
				s.Fields[name] = *f
			}
		}
		return s
	case *types.Interface:
		return &shape{Kind: "any"}
	}
	return &shape{Kind: types.TypeString(t, nil)}
}

// candidate is a field that wants a name: a struct's own, or one of a struct
// embedded in it.
type candidate struct {
	field
	depth  int
	tagged bool
}

// visible is the field encoding/json uses among those of one name: the least
// deep, then the one named by a tag; nil when two are left.
func visible(list []candidate) *field {
	least := slices.MinFunc(list, func(a, b candidate) int { return a.depth - b.depth }).depth
	list = slices.DeleteFunc(slices.Clone(list), func(c candidate) bool { return c.depth > least })
	if slices.ContainsFunc(list, func(c candidate) bool { return c.tagged }) {
		list = slices.DeleteFunc(list, func(c candidate) bool { return !c.tagged })
	}
	if len(list) > 1 {
		return nil
	}
	return &list[0].field
}

func addFields(found map[string][]candidate, x *types.Struct, open []types.Type, depth int, under bool) {
	for i := range x.NumFields() {
		f, tag := x.Field(i), reflect.StructTag(x.Tag(i))
		named, _, _ := strings.Cut(tag.Get("json"), ",")
		name, opts := jsonName(x, i)
		if name == "" {
			continue
		}
		if f.Embedded() && named == "" { // its fields sit beside the others
			e, behind := types.Unalias(f.Type()), under
			if p, ok := e.(*types.Pointer); ok {
				e, behind = types.Unalias(p.Elem()), true
			}
			if st, ok := e.Underlying().(*types.Struct); ok && !ownJSON(e) {
				if !slices.ContainsFunc(open, func(o types.Type) bool { return types.Identical(o, e) }) {
					addFields(found, st, append(slices.Clone(open), e), depth+1, behind)
				}
				continue
			}
		}
		found[name] = append(found[name], candidate{depth: depth, tagged: named != "", field: field{Under: under, Type: shapeOf(f.Type(), open), OmitZero: omits(f.Type(), opts), Required: tag.Get("workflow") == "required", Quoted: quoted(f.Type(), opts)}})
	}
}

// jsonName is the name encoding/json gives a field, "" when it writes none.
func jsonName(x *types.Struct, i int) (string, string) {
	f := x.Field(i)
	tag := reflect.StructTag(x.Tag(i)).Get("json")
	if tag == "-" || !f.Exported() && !f.Embedded() {
		return "", ""
	}
	name, opts, _ := strings.Cut(tag, ",")
	if name == "" {
		name = f.Name()
	}
	return name, opts
}

// omits reports whether a tag leaves the field's zero value out: omitzero for
// every kind, omitempty for all but a struct and a non-empty array.
func omits(t types.Type, opts string) bool {
	all := strings.Split(opts, ",")
	if slices.Contains(all, "omitzero") {
		return true
	}
	if !slices.Contains(all, "omitempty") {
		return false
	}
	switch x := t.Underlying().(type) {
	case *types.Struct:
		return false
	case *types.Array:
		return x.Len() == 0
	}
	return true
}

// quoted reports whether the tag's string option applies: to a string, a
// number or a bool, and to a pointer to one.
func quoted(t types.Type, opts string) bool {
	if p, ok := t.Underlying().(*types.Pointer); ok {
		t = p.Elem()
	}
	_, basic := t.Underlying().(*types.Basic)
	return basic && !ownJSON(t) && slices.Contains(strings.Split(opts, ","), "string")
}

// ownJSON reports whether a type encodes itself.
func ownJSON(t types.Type) bool {
	for _, x := range []types.Type{t, types.NewPointer(t)} {
		set := types.NewMethodSet(x)
		for _, m := range []string{"MarshalJSON", "UnmarshalJSON", "MarshalText"} {
			if set.Lookup(nil, m) != nil {
				return true
			}
		}
	}
	return false
}

// snapshot is a package's workflow.types.json: each payload's shape, by key.
type snapshot map[string]*shape

func readSnapshot(dir string) (snapshot, error) {
	b, err := os.ReadFile(filepath.Join(dir, SnapshotFile))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var s snapshot
	if err := json.Unmarshal(b, &s); err != nil {
		return nil, fmt.Errorf("%s: %w", filepath.Join(dir, SnapshotFile), err)
	}
	return s, nil
}

func (s snapshot) write(dir string) error {
	b, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, SnapshotFile), append(b, '\n'), 0o644)
}

// change is one difference that old or new code would misread.
type change struct {
	key  string
	what string
}

const (
	fixVersion  = "raise the flow's Version and keep the old body with its types, or keep the field"
	fixRequired = "tag it only once no saved payload without it can reach a reader"
	fixOmit     = "add omitzero to its json tag"
	fixInput    = "keep it as it was, or raise the flow's Version and keep the old body with its types"
)

// null reports whether the type's unset value is written as null.
func (s *shape) null() bool {
	return s.Pointer || slices.Contains([]string{"any", "list", "map", "bytes"}, s.Kind)
}

// diff compares a payload with the last release's.
func diff(old, now *shape, path string, input bool) []string {
	at := path
	if at == "" {
		at = "the value"
	}
	if old.Kind != now.Kind && !reads(old, now) {
		return []string{fmt.Sprintf("%s was %s and is now %s: %s", at, old.Kind, now.Kind, fixVersion)}
	}
	var out []string
	if input && old.null() != now.null() {
		word := map[bool]string{true: "null", false: "its zero value"}
		out = append(out, fmt.Sprintf("%s was saved as %s when unset in a call input and is now saved as %s, which stops waiting runs: %s", at, word[old.null()], word[now.null()], fixInput))
	}
	if old.Kind != now.Kind {
		return out
	}
	switch old.Kind {
	case "list", "array":
		if old.Len != now.Len {
			out = append(out, fmt.Sprintf("%s had %d elements and now has %d: %s", at, old.Len, now.Len, fixVersion))
		}
		return append(out, diff(old.Elem, now.Elem, path+"[]", input)...)
	case "map":
		if old.Key != now.Key {
			out = append(out, fmt.Sprintf("the keys of %s were %s and are now %s: %s", at, old.Key, now.Key, fixVersion))
		}
		return append(out, diff(old.Elem, now.Elem, path+"[]", input)...)
	}
	var added []string
	for _, name := range slices.Sorted(maps.Keys(now.Fields)) {
		if _, ok := old.Fields[name]; !ok {
			added = append(added, name)
		}
	}
	renamed := map[string]bool{}
	for _, name := range slices.Sorted(maps.Keys(old.Fields)) {
		was, p := old.Fields[name], strings.TrimPrefix(path+"."+name, ".")
		is, ok := now.Fields[name]
		if !ok {
			if i := slices.IndexFunc(added, func(a string) bool { return !renamed[a] && len(diff(was.Type, now.Fields[a].Type, "", false)) == 0 }); i >= 0 {
				renamed[added[i]] = true
				out = append(out, fmt.Sprintf("field %s (%s) is now called %s, so each side reads the other's as empty: %s", p, was.Type.Kind, added[i], fixVersion))
				continue
			}
			out = append(out, fmt.Sprintf("field %s (%s) is gone, so older code reads it as empty: %s", p, was.Type.Kind, fixVersion))
			continue
		}
		if is.Required && !was.Required {
			out = append(out, fmt.Sprintf("field %s is now workflow:\"required\", so a saved payload without it stops its run: %s", p, fixRequired))
		}
		if was.Quoted != is.Quoted {
			out = append(out, fmt.Sprintf("field %s changed the string option of its json tag, so neither side reads the other's: %s", p, fixVersion))
			continue
		}
		if input && !was.OmitZero && is.OmitZero {
			out = append(out, fmt.Sprintf("field %s now leaves its zero value out of a saved call input, which stops waiting runs: %s", p, fixInput))
		}
		if input && was.OmitZero && !is.OmitZero {
			out = append(out, fmt.Sprintf("field %s no longer leaves its zero value out of a saved call input, which stops waiting runs: %s", p, fixOmit))
		}
		if input && was.Under != is.Under && !(was.OmitZero && is.OmitZero) {
			out = append(out, fmt.Sprintf("field %s moved into or out of an embedded pointer, which leaves it out of a saved call input when nil and stops waiting runs: %s", p, fixInput))
		}
		then := was.Type
		if was.OmitZero && is.OmitZero && then.null() != is.Type.null() { // unset, it is in the bytes on neither side
			if input && then.Pointer {
				out = append(out, fmt.Sprintf("field %s wrote a zero that was set in a saved call input and now leaves it out, which stops waiting runs: %s", p, fixInput))
			}
			same := *then
			same.Pointer = is.Type.null()
			then = &same
		}
		out = append(out, diff(then, is.Type, p, input)...)
	}
	for _, name := range added {
		f, p := now.Fields[name], strings.TrimPrefix(path+"."+name, ".")
		if f.Required {
			out = append(out, fmt.Sprintf("field %s is new and workflow:\"required\", so a saved payload without it stops its run: %s", p, fixRequired))
		}
		if input && !f.OmitZero && !renamed[name] {
			out = append(out, fmt.Sprintf("field %s (%s) is new in a saved call input and writes bytes at its zero value, which stops waiting runs: %s", p, f.Type.Kind, fixOmit))
		}
	}
	return out
}

// bits are the sizes of the number kinds.
var bits = map[string]int{"int8": 8, "int16": 16, "int32": 32, "rune": 32, "int64": 64, "int": 64, "uint8": 8, "byte": 8, "uint16": 16, "uint32": 32, "uint64": 64, "uint": 64}

// reads reports whether every value of one shape reads into another kind. An
// any holds each number as a float64.
func reads(old, now *shape) bool {
	if now.Kind != "any" {
		return widens(old.Kind, now.Kind)
	}
	if bits[old.Kind] > 0 && !widens(old.Kind, "float64") || old.Elem != nil && old.Elem.Kind != "any" && !reads(old.Elem, now) {
		return false
	}
	for _, f := range old.Fields {
		if f.Type.Kind != "any" && !f.Quoted && !reads(f.Type, now) {
			return false
		}
	}
	return true
}

// widens reports whether every value of one kind reads into another.
func widens(old, now string) bool {
	a, b := bits[old], bits[now]
	if old == "float32" && now == "float64" {
		return true
	}
	if a > 0 && (now == "float64" || now == "float32") { // exact up to 53 and 24 bits: a 64-bit id would change
		return now == "float64" && a <= 32 || a <= 16
	}
	if a == 0 || b == 0 {
		return false
	}
	oldU, nowU := strings.HasPrefix(old, "u") || old == "byte", strings.HasPrefix(now, "u") || now == "byte"
	return oldU == nowU && b >= a || oldU && !nowU && b > a
}

// types checks the package's payloads against its snapshot, and its flows'
// versions against each other. With update set it writes the snapshot when
// every breaking change is accepted.
func (u *unit) types(dir string, opt Options) error {
	list := u.payloads()
	now := snapshot{}
	places := map[string][]payload{} // every place that writes a key, in source order: they may differ in type
	for _, p := range list {
		if hasTypeParam(p.typ, nil) {
			u.advise(p.pos, fmt.Sprintf("%s: the type is a type parameter here, so nothing is checked about it: make the call where its type is known", p.key))
			continue
		}
		places[p.key] = append(places[p.key], p)
		now[numbered(p.key, len(places[p.key]))] = shapeOf(p.typ, nil)
	}
	old, err := readSnapshot(dir)
	if err != nil {
		return err
	}
	broken := false
	tell := func(p payload, what string) {
		if slices.Contains(opt.Accept, p.key) {
			return
		}
		broken = true
		u.fail(p.pos, fmt.Sprintf("%s: %s", p.key, what))
	}
	alive := map[string]payload{}
	for _, p := range list {
		if alive[p.flow].key == "" {
			alive[p.flow] = p
		}
	}
	for _, key := range slices.Sorted(maps.Keys(places)) {
		at := places[key]
		var gone []*shape // what the last release had at this key and no place writes as it was
		for n := 1; old[numbered(key, n)] != nil; n++ {
			was := old[numbered(key, n)]
			if i := slices.IndexFunc(at, func(p payload) bool { return len(diff(was, shapeOf(p.typ, nil), "", p.input)) == 0 }); i >= 0 {
				at = slices.Delete(slices.Clone(at), i, i+1)
				continue
			}
			gone = append(gone, was)
		}
		for i, was := range gone[:min(len(gone), len(at))] {
			for _, w := range diff(was, shapeOf(at[i].typ, nil), "", at[i].input) {
				tell(at[i], w)
			}
		}
	}
	for _, key := range slices.Sorted(maps.Keys(old)) { // a version that is gone, while its runs may not be
		flow, isInput := strings.CutSuffix(key, " in")
		if isInput && strings.Count(key, " ") == 2 && // "report v1 in", not a call with the id "in"
			alive[flow].key == "" && !slices.Contains(opt.Accept, key) {
			broken = true
			u.fail(u.files[0].Package, fmt.Sprintf("%s: this version is gone, and its runs with it: keep the body until none is live, or accept it", key))
		}
	}
	u.across(tell)
	if !opt.Update || broken || len(now) == 0 && old == nil {
		return nil
	}
	return now.write(dir)
}

// numbered is the key of the n-th place that writes a payload.
func numbered(key string, n int) string {
	if n == 1 {
		return key
	}
	return fmt.Sprintf("%s#%d", key, n)
}

// hasTypeParam reports whether a payload's type is only known where a generic
// helper is called.
func hasTypeParam(t types.Type, open []types.Type) bool {
	t = types.Unalias(t)
	if slices.ContainsFunc(open, func(o types.Type) bool { return types.Identical(o, t) }) {
		return false
	}
	open = append(slices.Clone(open), t)
	switch x := t.(type) {
	case *types.TypeParam:
		return true
	case *types.Named:
		return hasTypeParam(x.Underlying(), open)
	case *types.Pointer:
		return hasTypeParam(x.Elem(), open)
	case *types.Slice:
		return hasTypeParam(x.Elem(), open)
	case *types.Array:
		return hasTypeParam(x.Elem(), open)
	case *types.Map:
		return hasTypeParam(x.Key(), open) || hasTypeParam(x.Elem(), open)
	case *types.Struct:
		for i := range x.NumFields() {
			if hasTypeParam(x.Field(i).Type(), open) {
				return true
			}
		}
	}
	return false
}

// across compares the inputs of a flow's versions, where one reads another's
// bytes: a schedule's tick, a next generation, a run taken over. A field the
// older version reads and the newer one no longer writes reads as empty.
func (u *unit) across(tell func(payload, string)) {
	byName := map[string][]*flowDef{}
	for _, d := range u.flows {
		if d.name != "" && !d.ref {
			byName[d.name] = append(byName[d.name], d)
		}
	}
	scheduled := map[string][]payload{}
	for _, p := range u.payloads() {
		if strings.Contains(p.key, " schedule ") {
			scheduled[p.flow] = append(scheduled[p.flow], p)
		}
	}
	lacks := func(older *flowDef, p payload, why string) {
		var walk func(was, is *shape, path string)
		walk = func(was, is *shape, path string) {
			at := strings.TrimPrefix(path, ".")
			if at == "" {
				at = "the value"
			}
			if was.Kind != is.Kind && !reads(was, is) {
				tell(p, fmt.Sprintf("%s is %s in version %d and %s here, so one cannot read the other's (%s): keep its type while version %d has a body", at, was.Kind, older.version, is.Kind, why, older.version))
				return
			}
			if was.Kind != is.Kind {
				return
			}
			if was.Elem != nil && is.Elem != nil {
				walk(was.Elem, is.Elem, path+"[]")
			}
			for _, name := range slices.Sorted(maps.Keys(was.Fields)) {
				f, sub := is.Fields[name], path+"."+name
				switch {
				case f.Type == nil:
					tell(p, fmt.Sprintf("field %s, which version %d reads, is not in it, so version %d reads it as empty (%s): keep the field while version %d has a body", strings.TrimPrefix(sub, "."), older.version, older.version, why, older.version))
				case f.Quoted != was.Fields[name].Quoted:
					tell(p, fmt.Sprintf("field %s has the string option of its json tag in one of this version and version %d, so neither reads the other's (%s)", strings.TrimPrefix(sub, "."), older.version, why))
				default:
					walk(was.Fields[name].Type, f.Type, sub)
				}
			}
		}
		walk(shapeOf(older.in, nil), shapeOf(p.typ, nil), "")
	}
	for name, defs := range byName {
		slices.SortFunc(defs, func(a, b *flowDef) int { return a.version - b.version })
		for i, older := range defs {
			for _, newer := range defs[i+1:] {
				if len(scheduled[name]) > 0 || older.continues || newer.continues || newer.upgrade {
					lacks(older, payload{key: versioned(newer) + " in", pos: newer.call.Pos(), typ: newer.in}, "one version's bytes reach the other")
				}
			}
			for _, s := range scheduled[name] {
				lacks(older, s, "a tick runs the current version, which may be the older one")
			}
		}
	}
}
