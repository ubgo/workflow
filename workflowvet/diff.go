package workflowvet

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

const (
	fixVersion  = "raise the flow's Version and keep the old body with its types, or keep the field"
	fixRequired = "tag it only once no saved payload without it can reach a reader"
	fixOmit     = "add omitzero to its json tag"
	fixInput    = "keep it as it was, or raise the flow's Version and keep the old body with its types"
)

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
	return append(out, diffFields(old, now, path, input)...)
}

// diffFields compares the fields of two structs: the old ones by name, each
// with the new one of its name or the one it seems to be called now, then the
// new ones.
func diffFields(old, now *shape, path string, input bool) (out []string) {
	at := func(name string) string { return strings.TrimPrefix(path+"."+name, ".") }
	var added []string
	for _, name := range slices.Sorted(maps.Keys(now.Fields)) {
		if _, ok := old.Fields[name]; !ok {
			added = append(added, name)
		}
	}
	renamed := map[string]bool{}
	for _, name := range slices.Sorted(maps.Keys(old.Fields)) {
		was := old.Fields[name]
		if is, ok := now.Fields[name]; ok {
			out = append(out, diffField(was, is, at(name), input)...)
			continue
		}
		if i := slices.IndexFunc(added, func(a string) bool { return !renamed[a] && len(diff(was.Type, now.Fields[a].Type, "", false)) == 0 }); i >= 0 {
			renamed[added[i]] = true
			out = append(out, fmt.Sprintf("field %s (%s) is now called %s, so each side reads the other's as empty: %s", at(name), was.Type.Kind, added[i], fixVersion))
			continue
		}
		out = append(out, fmt.Sprintf("field %s (%s) is gone, so older code reads it as empty: %s", at(name), was.Type.Kind, fixVersion))
	}
	for _, name := range added {
		f, p := now.Fields[name], at(name)
		if f.Required {
			out = append(out, fmt.Sprintf("field %s is new and workflow:\"required\", so a saved payload without it stops its run: %s", p, fixRequired))
		}
		if input && !f.OmitZero && !renamed[name] {
			out = append(out, fmt.Sprintf("field %s (%s) is new in a saved call input and writes bytes at its zero value, which stops waiting runs: %s", p, f.Type.Kind, fixOmit))
		}
	}
	return out
}

// diffField compares a field, at path p, with the last release's of the same
// name: first what its tags say, then its type.
func diffField(was, is field, p string, input bool) (out []string) {
	if is.Required && !was.Required {
		out = append(out, fmt.Sprintf("field %s is now workflow:\"required\", so a saved payload without it stops its run: %s", p, fixRequired))
	}
	if was.Quoted != is.Quoted { // its type says nothing more: neither side reads the value
		return append(out, fmt.Sprintf("field %s changed the string option of its json tag, so neither side reads the other's: %s", p, fixVersion))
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
	return append(out, diff(then, is.Type, p, input)...)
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
