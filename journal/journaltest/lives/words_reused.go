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
	if err := m.st.Prune(before); err != nil {
		m.Fatal(err, m.log)
	}
	if _, err := m.read(m.id); !errors.Is(err, journal.ErrNotFound) {
		return m
	}
	other := seed // the same order once more, or another one
	if m.tidies.Intn(3) == 0 {
		other += 1 << 20
	}
	n := g.life(m.TB, m.st, m.id, other)
	n.r = rand.New(rand.NewSource(seed + 3))
	n.older, n.refunds, n.refused = m.charges, m.refunds, m.refused
	n.log = append(append(m.log, "the order is deleted, and its id begins another one"), n.log...)
	for story, k := range m.count {
		n.count[story] += k
	}
	maps.Copy(n.contradicts, m.contradicts)
	n.count[idAgain]++
	backs := map[*charge]int{}
	for _, c := range n.older {
		backs[c] = c.back
	}
	if before.Equal(m.endedBy) && slices.ContainsFunc(n.older, func(c *charge) bool { return c.back > 0 }) {
		n.count[undoneIDAgain]++
	}
	n.live()
	for i, c := range n.older {
		if c.back != backs[c] {
			n.lie("the undo of an order gave back what an older one with its id did", "older charge %d of %s", i, c.path)
		}
	}
	if n.oldKey != "" {
		n.lie("an order sent the key of an older one with its id", "%s", n.oldKey)
	}
	if n.fault == "" {
		n.undoOldChildren(old[1:])
	}
	return n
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
