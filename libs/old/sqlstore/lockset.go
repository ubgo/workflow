package sqlstore

import (
	"slices"

	"github.com/ubgo/workflow/journal"
)

// lockSet is what one transaction knows of the locks on run rows.
//
// A lock taken down the tree is out of order (lockorder.go). So a write that can
// be run again reads the runs below the ones it read without a lock, unless it
// locked them before it began. It also reads so the runs above the parent it
// writes to: it only asks about them, and they may be busy. When such a write
// changes a run it read without a lock, or another write changed one meanwhile,
// it runs again with those locked first (relockError).
type lockSet struct {
	peeks  bool                   // this write can be run again, so it may read without a lock
	below  map[journal.RunID]bool // the runs to read so: children of the ones it read, those of ended generations too, and the runs above top
	top    map[journal.RunID]bool // the parents it writes to
	locked map[journal.RunID]bool // locked before the write began, or made by it
	relock []journal.RunID        // read without a lock, and changed
	trees  []journal.RunID        // locked with the live runs below them
	held   []journal.RunID        // locked as they were read
}

func newLockSet() lockSet {
	return lockSet{below: map[journal.RunID]bool{}, top: map[journal.RunID]bool{}, locked: map[journal.RunID]bool{}}
}

// unlocked reports whether the run is to be read without a lock.
func (l *lockSet) unlocked(id journal.RunID) bool {
	return l.peeks && l.below[id] && !l.locked[id]
}

// hasTree reports whether the run was locked with the live runs below it.
func (l *lockSet) hasTree(id journal.RunID) bool { return slices.Contains(l.trees, id) }

// follow notes which runs a run that was just read leads to.
func (l *lockSet) follow(id journal.RunID, st *journal.RunState) {
	if !l.peeks {
		return
	}
	if st.Parent != nil && (l.top[id] || l.below[id]) {
		l.below[st.Parent.Run] = true
	}
	for _, c := range st.Children {
		l.below[c.Run] = true
	}
	for _, p := range st.Past {
		for _, c := range p.Children {
			l.below[c.Run] = true
		}
	}
}

// peekDown lets the transaction read runs down the tree without a lock, and with
// upTo the ones above the run's parent. Only a write that can be run again may.
func (x *sqlTx) peekDown() {
	if x.s.pg() && !x.readOnly {
		x.locks.peeks = true
	}
}

// upTo says that the write changes nothing above the parent p names.
func (x *sqlTx) upTo(p *journal.Parent) {
	if p != nil {
		x.locks.top[p.Run] = true
	}
}
