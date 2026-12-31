package workflowvet

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

// takenRoles are the payloads a run keeps over a change of version and its new
// body reads again.
var takenRoles = []role{roleResult, roleChildResult, roleSignal}

// taken compares, for a body with UpgradeFrom, what it reads with what each
// version it takes over saved: a result at the same call id, a child's result,
// a signal of the same name. An older version whose body is gone, the usual
// case, is known from the last release's snapshot, and so is its input, which
// across compares only between two bodies. A version whose end is accepted is
// passed over. It returns the payloads of a gone version with a difference
// that is accepted, each with the key that is read in its place.
func (u *unit) taken(old, now snapshot, places map[payloadKey][]payload, accept []string, tell func(payload, string)) map[payloadKey]payloadKey {
	settled := map[payloadKey]payloadKey{}
	for _, d := range u.flows {
		if d.name == "" || d.ref || d.upgrade == 0 {
			continue
		}
		here := now.versions(d.name)
		all := old.versions(d.name)
		maps.Copy(all, here)
		for _, v := range slices.Sorted(maps.Keys(all)) {
			if v < d.upgrade || v >= d.version {
				continue
			}
			theirs := owner{d.name, v}
			saved, roles := now, takenRoles
			if !here[v] {
				if theirs.inputKey().acceptedIn(accept) {
					continue
				}
				saved, roles = old, append([]role{roleIn}, takenRoles...)
			}
			for _, key := range sortedKeys(places) {
				if key.owner != d.owner() || !slices.Contains(roles, key.role) {
					continue
				}
				older := key.withOwner(theirs)
				pair(saved.at(older), places[key], func(p payload, what string) {
					if !here[v] && p.key.acceptedIn(accept) {
						settled[older] = key
					}
					tell(p, fmt.Sprintf("version %d takes over the runs of version %d (UpgradeFrom) and reads what they saved: %s", d.version, v, takenFix.Replace(what)))
				})
			}
			u.unpaired(d, v, saved, places)
		}
	}
	return settled
}

// takesOver reports whether another body takes over the runs of a version.
func (u *unit) takesOver(o owner) bool {
	return slices.ContainsFunc(u.flows, func(d *flowDef) bool {
		return d.name == o.flow && !d.ref && d.upgrade > 0 && o.version >= d.upgrade && o.version < d.version
	})
}

// unpaired says which results of a body with UpgradeFrom may be those of a call
// of version v that taken could not find: an id that is an expression is known
// by its text only, and one side wrote it another way.
func (u *unit) unpaired(d *flowDef, v int, saved snapshot, places map[payloadKey][]payload) {
	mine, theirs := d.owner(), owner{d.name, v}
	for _, role := range []role{roleResult, roleChildResult} {
		var gone []string
		built := false
		for _, key := range sortedKeys(saved) {
			if key.owner == theirs && key.role == role && key.place == 0 && places[key.withOwner(mine)] == nil {
				gone, built = append(gone, key.id), built || saved[key].Built
			}
		}
		if len(gone) == 0 {
			continue
		}
		for _, key := range sortedKeys(places) {
			if p := places[key][0]; key.owner == mine && key.role == role && saved[key.withOwner(theirs)] == nil && (p.built || built) {
				u.advise(p.pos, fmt.Sprintf("%s: version %d takes over the runs of version %d (UpgradeFrom), which has no call with this id as it is written here, so nothing is checked about it: when it reads what %s saved there, write the id the same way", key, d.version, v, strings.Join(gone, " or ")))
			}
		}
	}
}

// takenFix turns a finding's advice into the one that holds between two
// versions: the version was raised already.
var takenFix = strings.NewReplacer(
	fixVersion, "read it with the older version's type, or take UpgradeFrom out and keep the old body until its runs end",
	fixInput, "read it with the older version's type, or take UpgradeFrom out and keep the old body until its runs end",
)
