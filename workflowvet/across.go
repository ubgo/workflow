package workflowvet

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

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
	for name, defs := range byName {
		slices.SortFunc(defs, func(a, b *flowDef) int { return a.version - b.version })
		for i, older := range defs {
			for _, newer := range defs[i+1:] {
				if len(scheduled[name]) > 0 || older.continues || newer.continues || newer.carries || newer.upgrade > 0 {
					lacks(shapeOf(older.in, nil), older.version, newer.input(), "one version's bytes reach the other", tell)
				}
			}
			for _, s := range scheduled[name] {
				lacks(shapeOf(older.in, nil), older.version, s, "a tick runs the current version, which may be the older one", tell)
			}
		}
	}
}

// input is the flow's own input as a payload.
func (d *flowDef) input() payload {
	return payload{key: versioned(d) + " in", pos: d.call.Pos(), typ: d.in}
}

// lacks tells of each field an older version's input has and p does not, or
// has in a form the other side cannot read.
func lacks(older *shape, version int, p payload, why string, tell func(payload, string)) {
	var walk func(was, is *shape, path string)
	walk = func(was, is *shape, path string) {
		at := strings.TrimPrefix(path, ".")
		if at == "" {
			at = "the value"
		}
		if was.Kind != is.Kind && !reads(was, is) {
			tell(p, fmt.Sprintf("%s is %s in version %d and %s here, so one cannot read the other's (%s): keep its type while version %d has a body", at, was.Kind, version, is.Kind, why, version))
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
				tell(p, fmt.Sprintf("field %s, which version %d reads, is not in it, so version %d reads it as empty (%s): keep the field while version %d has a body", strings.TrimPrefix(sub, "."), version, version, why, version))
			case f.Quoted != was.Fields[name].Quoted:
				tell(p, fmt.Sprintf("field %s has the string option of its json tag in one of this version and version %d, so neither reads the other's (%s)", strings.TrimPrefix(sub, "."), version, why))
			default:
				walk(was.Fields[name].Type, f.Type, sub)
			}
		}
	}
	walk(older, shapeOf(p.typ, nil), "")
}
