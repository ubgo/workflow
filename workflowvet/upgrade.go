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
// passed over.
func (c *typeCheck) taken() {
	for _, d := range c.flows {
		if d.name == "" || d.ref || d.upgrade == 0 {
			continue
		}
		here := c.now.versions(d.name)
		all := c.old.versions(d.name)
		maps.Copy(all, here)
		for _, v := range slices.Sorted(maps.Keys(all)) {
			if v < d.upgrade || v >= d.version {
				continue
			}
			c.takenFrom(d, owner{d.name, v}, here[v])
		}
	}
}

// takenFrom is taken for one older version, which is here when its body is.
func (c *typeCheck) takenFrom(d *flowDef, older owner, here bool) {
	saved, roles := c.now, takenRoles
	if !here {
		if older.inputKey().acceptedIn(c.acceptedKeys) {
			return
		}
		saved, roles = c.old, append([]role{roleIn}, takenRoles...)
	}
	for _, key := range sortedKeys(c.places) {
		if key.owner != d.owner() || !slices.Contains(roles, key.role) {
			continue
		}
		was := key.withOwner(older)
		pair(saved.at(was), c.places[key], func(p payload, what string) {
			if !here && p.key.acceptedIn(c.acceptedKeys) {
				c.settled[was] = key
			}
			c.tell(p, fmt.Sprintf("version %d takes over the runs of version %d (UpgradeFrom) and reads what they saved: %s", d.version, older.version, takenFix.Replace(what)))
		})
	}
	c.unpaired(d.owner(), older, saved)
}

// takesOver reports whether another body takes over the runs of a version.
func (u *unit) takesOver(o owner) bool {
	return slices.ContainsFunc(u.flows, func(d *flowDef) bool {
		return d.name == o.flow && !d.ref && d.upgrade > 0 && o.version >= d.upgrade && o.version < d.version
	})
}

// unpaired says which results of a body with UpgradeFrom may be those of a call
// of the older version that taken could not find: an id that is an expression
// is known by its text only, and one side wrote it another way.
func (c *typeCheck) unpaired(newer, older owner, saved snapshot) {
	for _, role := range []role{roleResult, roleChildResult} {
		var gone []string
		built := false
		for _, key := range sortedKeys(saved) {
			if key.owner == older && key.role == role && key.place == 0 && c.places[key.withOwner(newer)] == nil {
				gone, built = append(gone, key.id), built || saved[key].Built
			}
		}
		if len(gone) == 0 {
			continue
		}
		for _, key := range sortedKeys(c.places) {
			if p := c.places[key][0]; key.owner == newer && key.role == role && saved[key.withOwner(older)] == nil && (p.built || built) {
				c.advise(p.pos, fmt.Sprintf("%s: version %d takes over the runs of version %d (UpgradeFrom), which has no call with this id as it is written here, so nothing is checked about it: when it reads what %s saved there, write the id the same way", key, newer.version, older.version, strings.Join(gone, " or ")))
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
