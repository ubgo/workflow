package workflowvet

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
)

// owner is whose payload a key names: a version of a flow, or, with version 0,
// what has none: the flow of a schedule, and a function that no flow of its
// package reaches ("func Charge").
type owner struct {
	flow    string
	version int
}

func (o owner) String() string {
	if o.version == 0 {
		return o.flow
	}
	return fmt.Sprintf("%s v%d", o.flow, o.version)
}

// parseOwner reads what String wrote. An owner of a function comes from here too,
// so that one named like a version ("func v2") is the same owner on both ways.
func parseOwner(text string) owner {
	if i := strings.LastIndex(text, " v"); i >= 0 {
		number := text[i+len(" v"):]
		if v, err := strconv.Atoi(number); err == nil && v != 0 && strconv.Itoa(v) == number {
			return owner{text[:i], v}
		}
	}
	return owner{flow: text}
}

// inputKey is the key of what a version is started with.
func (o owner) inputKey() payloadKey { return payloadKey{owner: o, role: roleIn} }

// role is what a payload is to its owner.
type role string

const (
	roleIn          role = "in" // of a version of a flow, as roleOut; the others have an id
	roleOut         role = "out"
	roleSignal      role = "signal"
	roleInput       role = "input" // of a call, as roleResult
	roleResult      role = "result"
	roleChildInput  role = "child input"
	roleChildResult role = "child result"
	roleSchedule    role = "schedule"
)

var rolesWithID = []role{roleSignal, roleInput, roleResult, roleChildInput, roleChildResult, roleSchedule}

func (r role) hasID() bool { return slices.Contains(rolesWithID, r) }

// payloadKey names one payload of a package. Its text is what the snapshot
// file, a finding and Options.Accept hold.
type payloadKey struct {
	owner
	role role
	id   string // of the call, the signal or the schedule
	// place counts the calls that write one id, in source order: 2 and up are
	// in the text ("order v2 result charge#2"), and the first is 0.
	place int
}

func (k payloadKey) String() string {
	text := k.owner.String() + " " + string(k.role)
	if k.role.hasID() {
		text += " " + k.id
	}
	if k.place > 1 {
		text += "#" + strconv.Itoa(k.place)
	}
	return text
}

// atPlace is the key of the n-th place, from 1.
func (k payloadKey) atPlace(n int) payloadKey {
	k.place = 0
	if n > 1 {
		k.place = n
	}
	return k
}

// withOwner is the key of the same payload of another owner.
func (k payloadKey) withOwner(o owner) payloadKey {
	k.owner = o
	return k
}

// acceptedIn reports whether a list of texts, as Options.Accept is, names the key.
func (k payloadKey) acceptedIn(texts []string) bool { return slices.Contains(texts, k.String()) }

// parseKey reads what String wrote.
func parseKey(text string) (payloadKey, error) {
	var k payloadKey
	rest := text
	if i := strings.LastIndexByte(rest, '#'); i >= 0 {
		if n, err := strconv.Atoi(rest[i+1:]); err == nil && n > 1 && strconv.Itoa(n) == rest[i+1:] {
			rest, k.place = rest[:i], n
		}
	}
	from := 0
	if strings.HasPrefix(rest, "func ") { // the function may be called as a role is
		from = len("func ")
	}
	if !k.split(rest, from) && !k.split(rest, 0) {
		return payloadKey{}, fmt.Errorf("%q does not name a payload", text)
	}
	return k, nil
}

// split sets the owner, the role and the id from a text without its place. The
// first role in it counts, at from or later: an id may hold any words.
func (k *payloadKey) split(text string, from int) bool {
	for i := from; i < len(text); i++ {
		if text[i] != ' ' {
			continue
		}
		who, what := parseOwner(text[:i]), text[i+1:]
		if who.version != 0 && (what == string(roleIn) || what == string(roleOut)) {
			k.owner, k.role = who, role(what)
			return true
		}
		for _, r := range rolesWithID {
			if id, ok := strings.CutPrefix(what, string(r)+" "); ok {
				k.owner, k.role, k.id = who, r, id
				return true
			}
		}
	}
	return false
}

// sortedKeys lists the keys of a map in the order of their texts, as the
// snapshot file has them.
func sortedKeys[V any](m map[payloadKey]V) []payloadKey {
	return slices.SortedFunc(maps.Keys(m), func(a, b payloadKey) int { return strings.Compare(a.String(), b.String()) })
}
