package lives

import (
	"errors"
	"strings"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// runUndo undoes the order. In a group of undos its process may die half way, or it may be so
// slow that another process takes the undo over while the bank has its request. No order is started
// again meanwhile: docs/libraries/undo.md says never to, since the run knows nothing of an undo.
func (m *wordLife) runUndo(opts ...undo.Option) (undo.Result, error) {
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
	}
}
