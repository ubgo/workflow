package lives

import (
	"regexp"
	"slices"
	"strconv"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/agree"
	"github.com/ubgo/workflow/undo"
)

// What the person came to who reads why undo refuses.
const (
	byPerson        = "a person gave a charge back by hand"
	deletedByPerson = "a person gave back by hand what a deleted history did"
	chargedAgain    = "a charge of a deleted history was asked for again"
)

// giveBackByHand is the person who reads why undo refuses, and does word for word what it says:
// where it says so, they look at the bank and give back by hand what still stands of the name. They
// pass each name to Skip then, and undo goes on with the rest. What the two gave back is held to
// the bank.
func (m *wordLife) giveBackByHand(left *undo.NotCoveredError) {
	reasons := agree.Reasons(left)
	for _, name := range left.Keys {
		if !agree.SaysByHand(reasons[name]) {
			continue
		}
		of, isDeleted := m.behindName(name)
		for _, c := range of {
			if c.back > 0 {
				continue
			}
			c.back++
			m.count[byPerson]++
			if isDeleted {
				m.count[deletedByPerson]++
			}
			m.say("  a person reads %s (%s), and gives charge %d back by hand", name, reasons[name], slices.Index(m.charges, c))
		}
	}
}

// behindName are the charges that the bank has of a name of undo: those that the call asked for, or
// those of a generation whose history was deleted. What the children of such a generation did is
// not among them, since the name says nothing of it.
func (m *wordLife) behindName(name string) (of []*charge, isDeleted bool) {
	if at := deletedLine.FindStringSubmatch(name); at != nil {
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
	tries, err := m.readers().Tries(bg, []string{name})
	if err != nil {
		m.Fatal(err, m.log)
	}
	for _, id := range tries {
		for _, c := range m.charges {
			if c.run == id.Run && c.gen == id.Generation && slices.Contains(c.at, attemptPath(id.Attempt, c.path)) && c.isNamed([]string{name}) {
				of = append(of, c)
			}
		}
	}
	return of, false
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
