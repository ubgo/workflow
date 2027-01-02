package lives

import (
	"errors"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/agree"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// What the person came to who reads why undo refuses.
const (
	byPerson        = "a person gave a charge back by hand"
	deletedByPerson = "a person gave back by hand what a deleted history did"
	chargedAgain    = "a charge of a deleted history was asked for again"
	leftToUndo      = "a person left to undo what it knows by name"
	namedByPerson   = "a person gave that back too, and named it"
)

// chargeAgain puts a child before the rest of the order that charges, goes on as a second generation
// and fails there. A prune may delete its first one, and a reset starts the child again from there, so it
// asks for the same charge under the same key.
func (m *wordLife) chargeAgain() {
	second := &wordBody{steps: []wordStep{{id: "second", what: stepKeyed, goesOn: true}}, end: pick(m.r, "no", "later")}
	first := &wordBody{name: "flow-again", steps: []wordStep{{id: "first", what: stepKeyed, retry: m.r.Intn(2) == 0, goesOn: m.r.Intn(2) == 0}}, end: "done", next: second}
	m.top.steps = slices.Insert(m.top.steps, 0, wordStep{id: "again", what: stepChild, kid: first, goesOn: m.r.Intn(2) == 0})
	m.top.end = "no"
}

// giveBackByHand is the person who reads why undo refuses, and does word for word what it says:
// where it says so, they look at the bank and give back by hand what still stands of the name. They
// pass each name to Skip then, and undo goes on with the rest. What the two gave back is held to
// the bank.
//
// Of a deleted history undo may say that a payment can be that of a call it knows by name. The person
// then leaves those payments to undo, or gives them back too and names them as well: more are
// those names.
func (m *wordLife) giveBackByHand(left *undo.NotCoveredError) (more []string) {
	reasons := agree.Reasons(left)
	for _, name := range left.Keys {
		why := reasons[name]
		if !agree.SaysByHand(why) {
			continue
		}
		of, isDeleted := m.behindName(name)
		var known []*charge
		for _, call := range agree.KnownByName(why) {
			if tries, err := m.readers().TriesFrom(bg, call); err != nil || len(tries) == 0 && !m.isKnownToUndo(call) {
				m.Fatalf("undo names the call %q, and neither the history nor undo has one: %v, %s\n%s", call, err, why, m.log)
			}
			known = append(known, m.behindCall(call)...)
		}
		if len(known) > 0 && m.tidies.Intn(2) == 0 {
			of = append(of, known...)
			more = append(more, m.namesFrom(agree.KnownByName(why))...)
			m.count[namedByPerson]++
		} else if len(known) > 0 {
			of = slices.DeleteFunc(of, func(c *charge) bool { return slices.Contains(known, c) })
			m.count[leftToUndo]++
		}
		for _, c := range of {
			if c.back > 0 {
				continue
			}
			c.back++
			m.count[byPerson]++
			if isDeleted {
				m.count[deletedByPerson]++
			}
			m.say("  a person reads %s (%s), and gives charge %d back by hand", name, why, slices.Index(m.charges, c))
		}
	}
	return slices.DeleteFunc(more, func(name string) bool { return slices.Contains(left.Keys, name) })
}

// namesFrom are the names that a person passes to Skip for the calls: those that undo has for each
// and for all below it. Where undo shows another attempt of the call, it is the name that undo said.
func (m *wordLife) namesFrom(calls []string) (out []string) {
	all, err := m.names()
	if err != nil {
		m.Fatal(err, m.log)
	}
	for _, call := range calls {
		before := len(out)
		for _, name := range all {
			if name == call || strings.HasPrefix(name, call+"/") {
				out = append(out, name)
			}
		}
		if len(out) == before {
			out = append(out, call)
		}
	}
	return out
}

// behindName are the charges that the bank has of a name of undo: those that the call asked for, or
// those of a generation whose history was deleted. What the children of such a generation did is
// not among them, since the name says nothing of it.
func (m *wordLife) behindName(name string) (of []*charge, isDeleted bool) {
	at := deletedLine.FindStringSubmatch(name)
	if at == nil {
		return m.behindCall(name), false
	}
	run, ok := m.runAt(at[1])
	if !ok {
		return nil, true
	}
	gen, _ := strconv.Atoi(at[2])
	last, _ := strconv.Atoi(at[3]) // 0: the only attempt of the generation, or its newest
	for _, c := range m.charges {
		if c.run == run && c.gen == gen && (last == 0 || c.first <= last) {
			of = append(of, c)
			if last > 0 && c.try > last {
				m.count[chargedAgain]++
			}
		}
	}
	return of, true
}

// isKnownToUndo reports whether undo itself has a name at the place of the call or below it. So it is
// with a run that the store no longer keeps, of which the history has no call. Undo lists a run once,
// by the newest attempt that called it, and may tell of each attempt.
func (m *wordLife) isKnownToUndo(call string) bool {
	names, err := m.names()
	if err != nil {
		m.Fatal(err, m.log)
	}
	at := pathOf(call)
	return slices.ContainsFunc(names, func(name string) bool { return pathOf(name) == at || agree.IsBelow(pathOf(name), at) })
}

// behindCall are the charges that the call asked for, or the body, or what is below it. Of a run that
// the store no longer keeps they are those that the bank has of its place.
func (m *wordLife) behindCall(name string) (of []*charge) {
	tries, err := m.readers().TriesFrom(bg, name)
	if err != nil {
		m.Fatal(err, m.log)
	}
	if at := pathOf(name); len(tries) == 0 {
		for _, c := range m.charges {
			if _, err := m.read(c.run); errors.Is(err, journal.ErrNotFound) && agree.IsBelow(c.path, at) {
				of = append(of, c)
			}
		}
	}
	for _, id := range tries {
		for _, c := range m.charges {
			isOf := func(at string) bool {
				attempt, path, _ := strings.Cut(at, "/")
				return attempt == "a"+strconv.Itoa(id.Attempt) && (id.Key == journal.FromBody || path[strings.LastIndex(path, "/")+1:] == pathOf(id.Key))
			}
			if c.run == id.Run && c.gen == id.Generation && slices.ContainsFunc(c.at, isOf) && !slices.Contains(of, c) {
				of = append(of, c)
			}
		}
	}
	return of
}

// deletedLine is the name of a generation whose history was deleted, behind the calls that lead to it.
var deletedLine = regexp.MustCompile(`^(?:(.*)/)?g([0-9]+)(?:/a([0-9]+))?$`)

// runAt is the run that the calls of a name lead to.
func (m *wordLife) runAt(calls string) (run workflow.RunID, ok bool) {
	if calls == "" {
		return m.id, true
	}
	runs, err := m.readers().Runs(bg)
	if err != nil {
		m.Fatal(err, m.log)
	}
	for id, path := range runs {
		if path == pathOf(calls) {
			if ok { // a new key made another child there, and the name does not say which
				return "", false
			}
			run, ok = id, true
		}
	}
	return run, ok
}
