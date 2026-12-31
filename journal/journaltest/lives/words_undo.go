package lives

import (
	"errors"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// runUndo undoes the order. In a group of undos its process may die half way, or it may be so
// slow that another process takes the undo over while the bank has its request.
func (m *wordLife) runUndo(opts ...undo.Option) (undo.Result, error) {
	if !m.undos {
		return undo.Run(bg, m.st, m.id, m.actions(), opts...)
	}
	st := m.st.InlineStore
	if m.st.Forget != nil {
		if m.deaths.Intn(2) == 0 {
			st = &dyingStore{InlineStore: st, left: 1 + m.deaths.Intn(8)}
		}
		if m.deaths.Intn(2) == 0 {
			m.beside = func() {
				m.st.Forget() // the lease of the slow one is over
				res, err := undo.Run(bg, m.st, m.id, m.actions(), opts...)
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

// finishUndo undoes the order for good: who died is started again.
func (m *wordLife) finishUndo(opts ...undo.Option) (undo.Result, error) {
	for {
		res, err := m.runUndo(opts...)
		if err == nil || !m.undos || !errors.Is(err, errDied) && !errors.Is(err, journal.ErrLeaseLost) {
			return res, err
		}
		m.say("undo is cut off: %v", err)
	}
}
