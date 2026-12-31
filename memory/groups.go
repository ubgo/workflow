package memory

import (
	"context"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// WithGroupEnds keeps the ends of a Spawn's children apart from the parent's
// state, through journal.GroupTx, as a SQL backend does. A run does the same
// with and without it. It is off by default, and is for tests of a journal's
// GroupTx path.
func WithGroupEnds() Option {
	return optionFunc(func(b *Backend) { b.groups = map[groupID]*groupRow{} })
}

// groupID names one group of one parent.
type groupID struct {
	parent workflow.RunID
	group  string
}

// groupRow is a group kept apart: its size, its ends by index, and whether
// one end closed it.
type groupRow struct {
	size   int
	ends   map[int]journal.GroupChildEnd
	closed bool
}

// groupTable is the run map with the GroupTx ability.
type groupTable struct{ table }

// Update implements journal.Table. It hands the store the groupTable, not the
// table in it, so that a write finds the GroupTx methods.
func (t groupTable) Update(_ context.Context, fn func(journal.Tx) error) error {
	return t.b.update(t, fn)
}

// OpenGroup implements journal.GroupTx: it makes the row of a group, or leaves
// the one that is there.
func (t groupTable) OpenGroup(parent workflow.RunID, group string, size int) error {
	id := groupID{parent, group}
	t.touch(id)
	if t.b.groups[id] == nil {
		t.b.groups[id] = &groupRow{size: size, ends: map[int]journal.GroupChildEnd{}}
	}
	return nil
}

// touch keeps the group as it is while a Create may be undone.
func (t groupTable) touch(id groupID) {
	if t.b.undo != nil {
		t.b.undo.group(t.b, id)
	}
}

// row is the open group, or ErrNotFound.
func (t groupTable) row(parent workflow.RunID, group string) (*groupRow, error) {
	t.touch(groupID{parent, group})
	g := t.b.groups[groupID{parent, group}]
	if g == nil {
		return nil, fmt.Errorf("%w: group %s of run %s", journal.ErrNotFound, group, parent)
	}
	return g, nil
}

// EndChild implements journal.GroupTx: it keeps one child's end, and reports
// whether that end closed the group.
func (t groupTable) EndChild(parent workflow.RunID, group string, e journal.GroupChildEnd) (bool, error) {
	g, err := t.row(parent, group)
	if err != nil {
		return false, err
	}
	if e.Index < 0 || e.Index >= g.size {
		return false, fmt.Errorf("%w: child %d of a group of %d", journal.ErrMisuse, e.Index, g.size)
	}
	if had, ok := g.ends[e.Index]; g.closed || ok && had.From == e.From {
		return false, nil // closed, or a repeat of the end the index holds
	}
	g.ends[e.Index] = e
	g.closed = len(g.ends) == g.size
	return g.closed, nil
}

// TakeBackEnd implements journal.GroupTx: it forgets a child's end while the
// group is open.
func (t groupTable) TakeBackEnd(parent workflow.RunID, group string, index int) error {
	g, err := t.row(parent, group)
	if err == nil && !g.closed {
		delete(g.ends, index)
	}
	return err
}

// GroupEnds implements journal.GroupTx: the ends the group has, in no order.
func (t groupTable) GroupEnds(parent workflow.RunID, group string) ([]journal.ChildEnd, error) {
	g, err := t.row(parent, group)
	if err != nil {
		return nil, err
	}
	out := make([]journal.ChildEnd, 0, len(g.ends))
	for _, e := range g.ends {
		out = append(out, e.End)
	}
	return out, nil
}

// pruneGroups drops the groups of a run that is pruned.
func (b *Backend) pruneGroups(id workflow.RunID) {
	for k := range b.groups {
		if k.parent == id {
			delete(b.groups, k)
		}
	}
}
