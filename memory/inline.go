package memory

import (
	"context"

	"github.com/ubgo/workflow/journal"
)

// Inline returns a journal.InlineStore over the backend's own runs: the same
// journal.Store and run map the Backend writes, behind the same lock. Runs
// begun through it are run by workflow.RunInline, not claimed by a worker;
// it exists so the flow conformance suites run on this backend's journal.
func (b *Backend) Inline() journal.InlineStore { return inlineStore{b} }

// inlineStore takes the Journal and View of the Backend and adds the lock
// of a pass run inline: Begin and Settle are the journal.Store's own.
type inlineStore struct{ *Backend }

// Begin implements journal.RunLock.
func (s inlineStore) Begin(ctx context.Context, req journal.BeginRequest) (bg journal.Begun, err error) {
	err = s.locked(func() error {
		if bg, err = s.store.Begin(ctx, clone(req)); err == nil && req.Operator {
			s.meta[req.Run].leaseEnd = s.clock.Now().Add(operatorLease)
		}
		bg = clone(bg)
		return err
	})
	return bg, err
}

// Settle implements journal.RunLock.
func (s inlineStore) Settle(ctx context.Context, lease journal.Lease, set journal.Settlement) (cs []journal.Change, err error) {
	err = s.locked(func() error { cs, err = s.store.Settle(ctx, lease, clone(set)); return err })
	return clone(cs), err
}

// Forget drops the holds of passes run inline in this process, as a new
// process knows none of them: a run a dead pass left running is then taken
// over by the next Begin (journal.Store.Forget). Tests of a pass that dies
// use it.
func (s inlineStore) Forget() { s.store.Forget() }
