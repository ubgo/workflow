package lives

import (
	"context"
	"reflect"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// onceStore reads each run once. Most of the time of a life goes into views of a history that
// nobody changed since the last question about it.
type onceStore struct {
	journal.InlineStore
	seen map[workflow.RunID]seenRun
}

type seenRun struct {
	view journal.View
	err  error
}

// View implements journal.InlineStore.
func (o *onceStore) View(ctx context.Context, run workflow.RunID) (journal.View, error) {
	was, ok := o.seen[run]
	if !ok {
		was.view, was.err = o.InlineStore.View(ctx, run)
		o.seen[run] = was
	}
	return was.view, was.err
}

// asking lets the questions of ask share the views of the runs. They only read: nothing may
// write to the store meanwhile. A question that changed the view it was given would spoil the
// answer to the next one, so now and then the views are held to the store at the end.
func (m *wordLife) asking(ask func()) {
	st := m.st.InlineStore
	once := &onceStore{st, map[workflow.RunID]seenRun{}}
	m.st.InlineStore, m.whole.InlineStore = once, once
	defer func() { m.st.InlineStore, m.whole.InlineStore = st, st }()
	ask()
	if m.asked++; m.asked%20 != 1 || m.fault != "" {
		return
	}
	for run, was := range once.seen {
		if now, err := st.View(bg, run); (err == nil) != (was.err == nil) || !reflect.DeepEqual(now, was.view) {
			m.lie("a question changes the history that it reads", "run %s was %+v, and is %+v", run, was.view, now)
		}
	}
}
