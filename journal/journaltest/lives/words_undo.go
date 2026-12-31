package lives

import (
	"errors"
	"strings"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// runUndo undoes the order. In a group of undos its process may die half way, or it may be so
// slow that another process takes the undo over while the bank has its request.
func (m *wordLife) runUndo(opts ...undo.Option) (undo.Result, error) {
	if m.codecs.failsInUndo(); !m.undos {
		return undo.Run(bg, m.coded(m.st), m.id, m.actions(), opts...)
	}
	st := m.st.InlineStore
	if m.st.Forget != nil {
		if m.deaths.Intn(2) == 0 {
			st = &dyingStore{InlineStore: st, left: 1 + m.deaths.Intn(8)}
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
	res, err := undo.Run(bg, st, m.id, m.actions(), opts...)
	m.beside = nil
	if errors.Is(err, errDied) {
		m.count["a process died in an undo"]++
		m.st.Forget()
	}
	return res, err
}

// finishUndo undoes the order for good: who died is started again. A process may have died
// after it saved that the bank gave no answer, and before the undo run ended: the next undo
// ends that run with the saved error, and the one after it asks the bank again.
func (m *wordLife) finishUndo(opts ...undo.Option) (undo.Result, error) {
	old := 0
	for {
		res, err := m.runUndo(opts...)
		if err != nil && m.codecs.cutUndo() {
			m.say("undo is cut off by the codec: %v", err)
			continue
		}
		if err == nil || !m.undos {
			return res, err
		}
		isOld := strings.Contains(err.Error(), errLost.Error()) && old < len(m.charges) // the bank answers all by now
		if isOld {
			old++
		}
		if !isOld && !errors.Is(err, errDied) && !errors.Is(err, journal.ErrLeaseLost) {
			return res, err
		}
		m.say("undo is cut off: %v", err)
	}
}
