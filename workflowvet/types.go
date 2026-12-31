package workflowvet

import (
	"fmt"
	"slices"
)

// typeCheck compares a package's payload types with its snapshot, and its flows'
// versions with each other.
type typeCheck struct {
	*unit
	acceptedKeys []string // the keys of Options.Accept
	list         []payload
	places       map[payloadKey][]payload // every place that writes a key, in source order: they may differ in type
	old, now     snapshot                 // the last release's, nil without one, and this one's
	// settled has the payloads of a gone version with a difference that is
	// accepted, each with the key that is read in its place.
	settled map[payloadKey]payloadKey
	broken  bool // a change is not accepted
}

// checkTypes checks the package's payloads. With update set it writes the
// snapshot when every breaking change is accepted.
func (u *unit) checkTypes(dir string, opt Options) error {
	c := &typeCheck{unit: u, acceptedKeys: opt.Accept, list: u.payloads(), places: map[payloadKey][]payload{}, now: snapshot{}, settled: map[payloadKey]payloadKey{}}
	c.collect()
	var err error
	if c.old, err = readSnapshot(dir); err != nil {
		return err
	}
	c.compare()
	if !opt.Update || c.broken || len(c.now) == 0 && c.old == nil {
		return nil
	}
	c.keepTakenOver()
	return c.now.write(dir)
}

// collect finds what the package writes now, by key.
func (c *typeCheck) collect() {
	for _, p := range c.list {
		if hasTypeParam(p.typ, nil) {
			c.advise(p.pos, fmt.Sprintf("%s: the type is a type parameter here, so nothing is checked about it: make the call where its type is known", p.key))
			continue
		}
		c.places[p.key] = append(c.places[p.key], p)
		s := shapeOf(p.typ, nil)
		s.Built = p.built
		c.now[p.key.atPlace(len(c.places[p.key]))] = s
	}
}

// tell reports a breaking change of a payload, unless its key is accepted.
func (c *typeCheck) tell(p payload, what string) {
	if p.key.acceptedIn(c.acceptedKeys) {
		return
	}
	c.broken = true
	c.fail(p.pos, fmt.Sprintf("%s: %s", p.key, what))
}

// compare tells of what the last release's code, a run it saved, or another
// version would misread.
func (c *typeCheck) compare() {
	for _, key := range sortedKeys(c.places) {
		pair(c.old.at(key), c.places[key], c.tell)
	}
	c.gone()
	c.across()
	c.taken()
}

// gone tells of the versions that the last release had and this one has not,
// while their runs may still be there.
func (c *typeCheck) gone() {
	alive := map[owner]bool{}
	for _, p := range c.list {
		alive[p.key.owner] = true
	}
	for _, key := range sortedKeys(c.old) {
		ended := key == key.owner.inputKey() && !alive[key.owner] && !c.takesOver(key.owner)
		if key == (payloadKey{owner: key.owner, role: roleSchedule, id: "in"}) { // a schedule of this name counts as a version that is gone
			ended = true
		}
		if ended && !key.acceptedIn(c.acceptedKeys) {
			c.broken = true
			c.fail(c.files[0].Package, fmt.Sprintf("%s: this version is gone, and its runs with it: keep the body until none is live, or accept it", key))
		}
	}
}

// keepTakenOver puts what the versions saved whose runs are taken over into the
// next snapshot. Such runs may live for many releases, so the next ones are held
// to it too, until somebody accepts their end.
func (c *typeCheck) keepTakenOver() {
	for key, s := range c.old {
		if c.now[key] == nil && c.takesOver(key.owner) && !key.owner.inputKey().acceptedIn(c.acceptedKeys) {
			c.now[key] = s
		}
	}
	for older, newer := range c.settled { // from now on they are held to what was accepted
		for n := 1; c.now[older.atPlace(n)] != nil; n++ {
			delete(c.now, older.atPlace(n))
		}
		for i, s := range c.now.at(newer) {
			c.now[older.atPlace(i+1)] = s
		}
	}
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
