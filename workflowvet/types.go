package workflowvet

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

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
		s := shapeOf(p.typ, nil)
		s.Built = p.built
		now[numbered(p.key, len(places[p.key]))] = s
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
		pair(old.at(key), places[key], tell)
	}
	for _, key := range slices.Sorted(maps.Keys(old)) { // a version that is gone, while its runs may not be
		flow, isInput := strings.CutSuffix(key, " in")
		if isInput && strings.Count(key, " ") == 2 && // "report v1 in", not a call with the id "in"
			alive[flow].key == "" && !u.takesOver(flow) && !slices.Contains(opt.Accept, key) {
			broken = true
			u.fail(u.files[0].Package, fmt.Sprintf("%s: this version is gone, and its runs with it: keep the body until none is live, or accept it", key))
		}
	}
	u.across(tell)
	settled := u.taken(old, now, places, opt.Accept, tell)
	if !opt.Update || broken || len(now) == 0 && old == nil {
		return nil
	}
	for key, s := range old {
		// Runs of a version that is taken over may live for many releases, so the
		// next ones are held to what it saved too, until somebody accepts its end.
		if flow := versionOf(key); now[key] == nil && u.takesOver(flow) && !slices.Contains(opt.Accept, flow+" in") {
			now[key] = s
		}
	}
	for older, newer := range settled { // from now on they are held to what was accepted
		for n := 1; now[numbered(older, n)] != nil; n++ {
			delete(now, numbered(older, n))
		}
		for i, s := range now.at(newer) {
			now[numbered(older, i+1)] = s
		}
	}
	return now.write(dir)
}

// pair compares the older shapes of one payload with the places that write or
// read it now: a shape some place still has is fine, and the others are
// compared in order.
func pair(older []*shape, at []payload, tell func(payload, string)) {
	var gone []*shape
	for _, was := range older {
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
