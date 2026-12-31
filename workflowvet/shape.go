package workflowvet

import (
	"fmt"
	"go/types"
	"reflect"
	"slices"
	"strings"
)

// shape is a type as encoding/json writes and reads it.
type shape struct {
	Kind   string           `json:"kind"`           // bool, string, int64, float64, any, bytes, list, array, map, object, or a type that encodes itself
	Elem   *shape           `json:"elem,omitempty"` // list, array, map
	Len    int64            `json:"len,omitempty"`  // array
	Key    string           `json:"key,omitempty"`  // map
	Fields map[string]field `json:"fields,omitempty"`
	// Pointer: its unset value is written as null, not as its type's zero.
	Pointer bool `json:"pointer,omitempty"`
	// Built, on a payload of a call: its key holds the text of an id that is an
	// expression, not the id.
	Built bool `json:"built,omitempty"`
}

type field struct {
	Type     *shape `json:"type"`
	OmitZero bool   `json:"omitZero,omitempty"` // its tag leaves its zero out of the bytes
	Required bool   `json:"required,omitempty"`
	Under    bool   `json:"under,omitempty"`  // it sits behind an embedded pointer, which writes nothing when nil
	Quoted   bool   `json:"quoted,omitempty"` // the tag's string option: a number or a bool inside a string
}

// null reports whether the type's unset value is written as null.
func (s *shape) null() bool {
	return s.Pointer || slices.Contains([]string{"any", "list", "map", "bytes"}, s.Kind)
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
		found[name] = append(found[name], candidate{depth: depth, tagged: named != "", field: field{
			Under:    under,
			Type:     shapeOf(f.Type(), open),
			OmitZero: omits(f.Type(), opts),
			Required: tag.Get("workflow") == "required",
			Quoted:   quoted(f.Type(), opts),
		}})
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
