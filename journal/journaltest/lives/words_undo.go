package lives

import (
	"errors"
	"slices"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// runUndo undoes the order. In a group of undos its process may die half way, or it may be so
// slow that another process takes the undo over while the bank has its request, or that somebody
// starts the order again meanwhile.
func (m *wordLife) runUndo(opts ...undo.Option) (undo.Result, error) {
	m.isUndone = false
	of := m.attempts()
	defer m.marks(of)
	if m.codecs.failsInUndo(); !m.undos {
		res, err := undo.Run(bg, m.coded(m.st), m.id, m.actions(), opts...)
		m.noteUndone(res)
		return res, err
	}
	st := m.st.InlineStore
	var dying *dyingStore
	if m.st.Forget != nil {
		if m.deaths.Intn(2) == 0 {
			dying = &dyingStore{InlineStore: st, left: 1 + m.deaths.Intn(8)}
			st = dying
		}
		if m.deaths.Intn(2) == 0 {
			m.beside = func() {
				if m.isBetween && m.tidies.Intn(2) == 0 { // nobody tells an operator that an undo is at work
					m.marks(of)
					m.startAgainBeside()
					return
				}
				m.st.Forget() // the lease of the slow one is over
				res, err := undo.Run(bg, m.coded(m.st), m.id, m.actions(), opts...)
				m.count["an undo was taken over by another"]++
				m.say("another undo, at the same time: %v, passed %v, %v", res.Undone, res.Passed, err)
			}
		}
	}
	res, err := undo.Run(bg, m.coded(st), m.id, m.actions(), opts...)
	m.beside = nil
	if errors.Is(err, errDied) {
		m.count["a process died in an undo"]++
	}
	if errors.Is(err, errDied) || dying.isDead() { // without an error it died after the money was back
		m.st.Forget()
	}
	m.lostNo = m.lostNo || errors.Is(err, journal.ErrLeaseLost) || errors.Is(err, errDied) // nobody saved what the bank said last
	m.noteUndone(res)
	m.endCancelled()
	if m.tidies.Intn(2) == 0 {
		m.cancelUndone()
	}
	return res, err
}

const againBeside = "an order was started again while an undo was at work"

// startAgainBeside is an operator who knows nothing of the undo that is at work.
func (m *wordLife) startAgainBeside() {
	m.count[againBeside]++
	m.say("the order is started again while an undo is at work")
	if m.tidies.Intn(2) == 0 {
		m.resume()
	} else {
		m.reset()
	}
	m.say("the undo goes on")
}

// marks notes that an undo asked the bank for a refund of this attempt: from then on nobody may
// build on what the attempt did.
func (m *wordLife) marks(attempt int) {
	if m.isUndone {
		m.undoneIn = attempt
	}
}

func (m *wordLife) isUndoneNow() bool { return m.undoneIn > 0 && m.undoneIn == m.attempts() }

const overOlderBack = "a reset without a new key after an undo of what older attempts did"

// buildsOnBack reports whether the current attempt of the run, or of one that it started, asked for
// a charge which undo gave back, or kept the call that did. An undo that gave back what older attempts
// did alone, under keys that an operator replaced since, holds nobody: nothing of it is kept or asked
// for again. What the order gave back itself holds nobody either: that is its own history.
func (m *wordLife) buildsOnBack(run workflow.RunID) bool {
	v, err := m.st.View(bg, run)
	if err != nil { // pruned
		return false
	}
	for _, c := range m.charges {
		isKept := func(r journal.Record) bool {
			return r.Attempt == c.try && pathOf(r.Key) == c.path[strings.LastIndex(c.path, "/")+1:]
		}
		if c.run == run && c.gen == v.Generation && c.byUndo && (c.try == v.Attempt || slices.ContainsFunc(v.Records, isKept)) {
			return true
		}
	}
	return slices.ContainsFunc(v.Children, func(l journal.ChildLink) bool { return m.buildsOnBack(l.Run) })
}

// holdRefused asks the store for what it has to refuse: nothing moves by it.
func (m *wordLife) holdRefused(what string, opts ...workflow.InlineOption) {
	attempt, n := m.attempts(), len(m.charges)
	err := m.play(opts...)
	m.count[what+" was refused after an undo"]++
	var forward *journal.ForwardError
	switch {
	case m.attempts() != attempt || len(m.charges) != n:
		m.lie(what+" goes on over what an undo gave back", "attempt %d, %d charges more: %v", m.attempts(), len(m.charges)-n, err)
	case len(opts) == 0 && !errors.As(err, &forward):
		m.lie(what+" after an undo is not refused as one that goes back", "%v", err)
	case err == nil:
		m.lie(what+" after an undo is not refused", "attempt %d", attempt)
	}
}

// finishUndo undoes the order for good: who died is started again. A process may have died
// after it saved that the bank gave no answer, and before the undo run ended: the next undo
// ends that run with the saved error, and the one after it asks the bank again.
func (m *wordLife) finishUndo(opts ...undo.Option) (undo.Result, error) {
	old, again := 0, 0
	for {
		res, err := m.runUndo(opts...)
		if err != nil && m.codecs.cutUndo() {
			m.say("undo is cut off by the codec: %v", err)
			continue
		}
		if err == nil && len(m.isAsked) > 0 && m.undos && again < 3 {
			again++ // the next undo meets the run that was cancelled
			continue
		}
		if len(m.isAsked) > 0 && err == nil {
			m.count["an undo run that was asked to stop is left as it was"]++
		}
		if err == nil || !m.undos {
			return res, err
		}
		said := err.Error()
		isCut := m.codecs != nil && strings.Contains(said, errRefused.Error())              // the codec opens and seals all by now
		isOld := (isCut || strings.Contains(said, errLost.Error())) && old < len(m.charges) // and the bank answers all
		if isOld {
			old++
		}
		if m.lostNo && strings.Contains(err.Error(), errNo.Error()) {
			// The bank told it to a worker without its lease, and nobody saved it. The next undo has a new key.
			m.lostNo = false
			m.count["an undo heard a no that nobody had saved"]++
			m.say("undo hears the no again: %v", err)
			continue
		}
		if !isOld && !errors.Is(err, errDied) && !errors.Is(err, journal.ErrLeaseLost) {
			return res, err
		}
		m.say("undo is cut off: %v", err)
		m.holdWithoutActions()
	}
}

const askedWithoutAction = "undo was asked without the action of an undo that was cut off"

// holdWithoutActions is a program that has none of the undo actions, asked after an undo was cut off. The bank may
// have given a charge back to that undo, which never heard of it. What undo says then of such a charge has to tell
// of the undo that began, or a person who reads it gives the money back once more. Where the bank refused, nothing is
// back, and nothing has to be said. A program that has the actions sees the same in the plan.
func (m *wordLife) holdWithoutActions() {
	st := m.coded(m.st)
	knows, _ := undo.Plan(bg, st, m.id, m.actions())
	lacks, err := undo.Plan(bg, st, m.id, nil)
	for _, e := range knows.Effects {
		began, missing := m.st.View(bg, e.Undo.ID)
		if missing != nil || !m.hasGivenBackTo(began.Instance) {
			continue
		}
		if !e.Undone && !e.Began {
			m.lie("a plan of undo does not show that the bank was asked to give a charge back", "%+v", e)
		}
		i := slices.IndexFunc(lacks.NotCovered, func(n undo.NotCovered) bool { return n.Key == e.Key })
		if i < 0 {
			if err == nil {
				m.lie("undo has no action for a charge, and does not ask about it", "%s", e.Key)
			}
			continue
		}
		m.count[askedWithoutAction]++
		if why := lacks.NotCovered[i].Why; !strings.Contains(why, "began") && !strings.Contains(why, "gave this one back") {
			m.lie("undo asks for a charge to be given back by hand, and does not say that an undo of it began", "%s: %s", e.Key, why)
		}
	}
}

// hasGivenBackTo reports whether the bank gave something back to the run of this instance.
func (b *wordBank) hasGivenBackTo(instance string) bool {
	for key, isBack := range b.refunds {
		if isBack && strings.HasPrefix(key, instance+"/") {
			return true
		}
	}
	return false
}
