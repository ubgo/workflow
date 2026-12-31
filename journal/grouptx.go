package journal

import (
	"errors"
	"fmt"
	"time"
)

// GroupTx is an optional ability of a Tx: it keeps the ends of a Spawn's group
// apart from the parent's state, so a child's end saves one end, and only the
// last one loads the parent. Without it every end rewrites the parent under its
// lock, which a fan-out of n children pays O(n²) for.
//
// A group is named by its parent and the address of the Spawn record that
// opened it (instance, attempt and key), so an attempt that starts again opens
// a new group, and ends sent to the old one are history.
//
// Its methods run inside the Update that called them and are saved or
// dropped with it.
type GroupTx interface {
	// OpenGroup opens the group of size children. Opening it again changes
	// nothing.
	OpenGroup(parent RunID, group string, size int) error
	// EndChild keeps one child's end and reports whether it closed the group:
	// every index from 0 to size-1 now holds an end. Exactly one call of a
	// group returns true. An end with the From the index already holds saves
	// nothing (a repeat), one with another From replaces it (the next
	// attempt of a child whose end was taken back), and a closed group keeps
	// nothing. A group it never opened is ErrNotFound; an index out of range
	// is ErrMisuse.
	EndChild(parent RunID, group string, end GroupChildEnd) (closed bool, err error)
	// TakeBackEnd withdraws the end at index, for a resume or reset of that
	// child alone. The journal calls it only before the group closed (it
	// refuses once the parent took Done); on a closed group it changes
	// nothing.
	TakeBackEnd(parent RunID, group string, index int) error
	// GroupEnds returns the ends the group holds, in any order.
	GroupEnds(parent RunID, group string) ([]ChildEnd, error)
}

// GroupChildEnd is one child's end as a GroupTx keeps it.
type GroupChildEnd struct {
	Index int      // the child's place in the group, from 0
	From  string   // the delivery id of the child's attempt that sent it
	End   ChildEnd // how the child ended
}

// errNotApart says the group's ends live in the parent's state: a Tx without
// GroupTx, a Call's slot, a ReportEach group (each end is a delivery to the
// parent anyway), or a group opened before the Tx had the ability.
var errNotApart = errors.New("journal: the group's ends live in the parent")

// apart reports whether a child's group may keep its ends apart.
func apart(tx Tx, p *Parent) (GroupTx, bool) {
	if w, watched := tx.(*watchTx); watched {
		tx = w.Tx // the abilities are the table's own
	}
	gt, ok := tx.(GroupTx)
	return gt, ok && p.Size > 0 && !p.Each
}

// openApart opens a group apart when the Tx can, and marks the parent's
// group with its address. A group state left by an earlier address of the
// same key (an attempt or generation that started again) is replaced.
func openApart(tx Tx, parent *RunState, at Address, p *Parent) error {
	gt, ok := apart(tx, p)
	if !ok {
		return nil
	}
	if g := parent.Groups[at.Key]; g != nil && (g.Apart == p.Address || g.Apart == "") {
		return nil // opened already, or a group that keeps its ends in the parent
	}
	if err := gt.OpenGroup(parent.Run, p.Address, p.Size); err != nil {
		return err
	}
	parent.Groups[at.Key] = &GroupState{Size: p.Size, Counts: p.Counts, Apart: p.Address}
	return nil
}

// endApart saves a child's end in its group, and when it closed the group,
// sends Done to the parent: the only time a fan-out's end loads the parent. It
// returns errNotApart when the end belongs in the parent's state.
func endApart(tx Tx, st *RunState, now time.Time) error {
	p := st.Parent
	gt, ok := apart(tx, p)
	at, named := ParseAddress(p.Address)
	if !ok || !named {
		return errNotApart
	}
	closed, err := gt.EndChild(p.Run, p.Address, GroupChildEnd{Index: p.Index, From: st.endDelivery(at, "end"), End: st.childEnd()})
	if errors.Is(err, ErrNotFound) {
		return errNotApart
	}
	if err != nil || !closed {
		return err
	}
	up, err := callerOf(tx, st)
	if err != nil || up == nil {
		return err
	}
	if g := up.group; up.call == nil || g == nil || g.Sealed || g.Apart != p.Address {
		return nil // the call moved on: the group's ends are history
	}
	ends, err := gt.GroupEnds(p.Run, p.Address)
	if err != nil {
		return err
	}
	return up.deliverDone(ends, now)
}

// refuseLostEnds refuses an end for a group whose ends are kept apart but whose
// Tx no longer has them: keeping it in the parent would never close it.
func refuseLostEnds(g *GroupState, p *Parent) error {
	if g != nil && g.Apart != "" && g.Apart == p.Address {
		return fmt.Errorf("%w: the ends of group %s are kept apart, and the table has no group ends for it", ErrMisuse, p.Address)
	}
	return nil
}

// takeBackApart withdraws a child's end from a group kept apart; closed
// means the parent took Done already, and nothing was withdrawn.
func takeBackApart(tx Tx, g *GroupState, p *Parent) (handled, closed bool, err error) {
	if g == nil || g.Apart == "" || g.Apart != p.Address {
		return false, false, nil
	}
	if g.Sealed {
		return true, true, nil
	}
	gt, ok := apart(tx, p)
	if !ok {
		return true, false, refuseLostEnds(g, p)
	}
	return true, false, gt.TakeBackEnd(p.Run, p.Address, p.Index)
}
