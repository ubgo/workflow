package lives

import (
	"errors"
	"maps"
	"math/rand"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

const (
	idAgain       = "an order began under the id of one that was deleted"
	undoneIDAgain = "the undo runs of the deleted order were still there"
	oldChildAlone = "a child of the deleted order was undone alone"
	oldParentGave = "the deleted order had given back what that child did"
)

// allRuns is more than a life has.
const allRuns = 1000

// fewCuts is how often a prune of one run is asked for before the life gives up: an order whose undo
// is not over stays for ever.
const fewCuts = 50

// endForGood cancels the order unless it is over. Who deletes what ended before this time
// deletes the order, and not the undo that comes after it.
func (m *wordLife) endForGood() {
	if v := m.view(); !v.Status.Ended() && len(namesOfCalls(v)) > 0 {
		m.cancel()
		m.say("the order is cancelled")
	}
	m.endedBy = m.over.Now()
}

// useIDAgain deletes the order, and begins another one under its id. The bank has the book of both:
// what the new one pays is paid and given back once, and nothing of the old one moves again.
func (m *wordLife) useIDAgain(g WordGroup, seed int64) *wordLife {
	old, err := newWholeStore(m.st).tree(m.id)
	if err != nil {
		m.Fatal(err, m.log)
	}
	if !old[0].Status.Ended() || m.endedBy.IsZero() {
		return m
	}
	before := m.endedBy
	if m.tidies.Intn(4) == 0 { // all that ended goes
		before = m.over.Now().Add(time.Hour)
	}
	n, cuts := allRuns, 1
	if m.tidies.Intn(2) == 0 { // the prune is cut off: what the order had started is still there
		n, cuts = 1, fewCuts // it takes the oldest run first, and the store may hold those of other lives
	}
	isGone := false
	for ; cuts > 0 && !isGone; cuts-- {
		if err := m.st.Prune(before, n); err != nil {
			m.Fatal(err, m.log)
		}
		_, err := m.read(m.id)
		isGone = errors.Is(err, journal.ErrNotFound)
	}
	if !isGone {
		return m
	}
	other := seed // the same order once more, or another one
	if m.tidies.Intn(3) == 0 {
		other += 1 << 20
	}
	now := g.life(m.TB, m.st, m.id, other)
	now.r = rand.New(rand.NewSource(seed + 3))
	now.older, now.refunds, now.refused = m.charges, m.refunds, m.refused
	now.log = append(append(m.log, "the order is deleted, and its id begins another one"), now.log...)
	for story, k := range m.count {
		now.count[story] += k
	}
	maps.Copy(now.contradicts, m.contradicts)
	now.count[idAgain]++
	backs := map[*charge]int{}
	for _, c := range now.older {
		backs[c] = c.back
	}
	if before.Equal(m.endedBy) && slices.ContainsFunc(now.older, func(c *charge) bool { return c.back > 0 }) {
		now.count[undoneIDAgain]++
	}
	now.live()
	for i, c := range now.older {
		if c.back != backs[c] {
			now.lie("the undo of an order gave back what an older one with its id did", "older charge %d of %s", i, c.path)
		}
	}
	if now.oldKey != "" {
		now.lie("an order sent the key of an older one with its id", "%s", now.oldKey)
	}
	if now.fault == "" {
		now.undoOldChildren(old[1:])
	}
	return now
}

// undoOldChildren undoes each child of the deleted order alone. Nobody knows any more whether the order
// had given it back.
func (m *wordLife) undoOldChildren(kids []journal.View) {
	if _, err := m.read(m.id); err != nil {
		return
	}
	for _, kid := range kids {
		if v, err := m.read(kid.Run); err != nil || v.Instance != kid.Instance {
			continue
		}
		isBack := slices.ContainsFunc(m.older, func(c *charge) bool { return c.run == kid.Run && c.back > 0 })
		m.count[oldChildAlone]++
		if isBack {
			m.count[oldParentGave]++
		}
		res, err := undo.Run(bg, m.st.InlineStore, kid.Run, m.actions())
		m.say("undo of the old child %s alone: %v, passed %v, %v", workflow.RunID(kid.Flow), res.Undone, res.Passed, err)
		for i, c := range m.older {
			if c.back > 1 {
				m.lie("a child of a deleted order was given back twice, since its id names another one", "older charge %d of %s", i, c.path)
			}
		}
	}
}
