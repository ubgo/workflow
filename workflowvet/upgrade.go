package workflowvet

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
)

// takenRoles are the payloads a run keeps over a change of version and its new
// body reads again.
var takenRoles = []string{"result ", "child result ", "signal "}

// taken compares, for a body with UpgradeFrom, what it reads with what each
// version it takes over saved: a result at the same call id, a child's result,
// a signal of the same name. An older version whose body is gone, the usual
// case, is known from the last release's snapshot, and so is its input, which
// across compares only between two bodies. A version whose end is accepted is
// passed over. It returns the payloads of a gone version with a difference
// that is accepted, each with the key that is read in its place.
func (u *unit) taken(old, now snapshot, places map[string][]payload, accept []string, tell func(payload, string)) map[string]string {
	settled := map[string]string{}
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
			saved, roles := now, takenRoles
			if !here[v] {
				if slices.Contains(accept, fmt.Sprintf("%s v%d in", d.name, v)) {
					continue
				}
				saved, roles = old, append([]string{"in"}, takenRoles...)
			}
			for _, key := range slices.Sorted(maps.Keys(places)) {
				role, mine := strings.CutPrefix(key, versioned(d)+" ")
				if !mine || !slices.ContainsFunc(roles, func(r string) bool { return role == r || strings.HasSuffix(r, " ") && strings.HasPrefix(role, r) }) {
					continue
				}
				older := fmt.Sprintf("%s v%d %s", d.name, v, role)
				pair(saved.at(older), places[key], func(p payload, what string) {
					if !here[v] && slices.Contains(accept, p.key) {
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

// takesOver reports whether another body takes over the runs of "report v1".
func (u *unit) takesOver(version string) bool {
	return slices.ContainsFunc(u.flows, func(d *flowDef) bool {
		number, mine := strings.CutPrefix(version, d.name+" v")
		v, err := strconv.Atoi(number)
		return mine && err == nil && !d.ref && d.upgrade > 0 && v >= d.upgrade && v < d.version
	})
}

// versionOf is the "report v1" at the start of a snapshot's key.
func versionOf(key string) string {
	flow, rest, _ := strings.Cut(key, " ")
	version, _, _ := strings.Cut(rest, " ")
	return flow + " " + version
}

// unpaired says which results of a body with UpgradeFrom may be those of a call
// of version v that taken could not find: an id that is an expression is known
// by its text only, and one side wrote it another way.
func (u *unit) unpaired(d *flowDef, v int, saved snapshot, places map[string][]payload) {
	for _, role := range []string{"result ", "child result "} {
		mine, theirs := versioned(d)+" "+role, fmt.Sprintf("%s v%d %s", d.name, v, role)
		var gone []string
		built := false
		for _, key := range slices.Sorted(maps.Keys(saved)) {
			id, ok := strings.CutPrefix(key, theirs)
			if ok && places[mine+id] == nil && !numberedAgain(saved, key) {
				gone, built = append(gone, id), built || saved[key].Built
			}
		}
		if len(gone) == 0 {
			continue
		}
		for _, key := range slices.Sorted(maps.Keys(places)) {
			id, ok := strings.CutPrefix(key, mine)
			if p := places[key][0]; ok && saved[theirs+id] == nil && (p.built || built) {
				u.advise(p.pos, fmt.Sprintf("%s: version %d takes over the runs of version %d (UpgradeFrom), which has no call with this id as it is written here, so nothing is checked about it: when it reads what %s saved there, write the id the same way", key, d.version, v, strings.Join(gone, " or ")))
			}
		}
	}
}

// numberedAgain reports whether a key is a later place of another one's.
func numberedAgain(s snapshot, key string) bool {
	i := strings.LastIndexByte(key, '#')
	if i < 0 || s[key[:i]] == nil {
		return false
	}
	_, err := strconv.Atoi(key[i+1:])
	return err == nil
}

// takenFix turns a finding's advice into the one that holds between two
// versions: the version was raised already.
var takenFix = strings.NewReplacer(
	fixVersion, "read it with the older version's type, or take UpgradeFrom out and keep the old body until its runs end",
	fixInput, "read it with the older version's type, or take UpgradeFrom out and keep the old body until its runs end",
)
