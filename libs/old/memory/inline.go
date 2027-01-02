package memory

import (
	"context"
	"time"

	"github.com/ubgo/workflow/journal"
)

// Inline returns the store that workflow.RunInline takes (workflow.Store),
// over the runs of this backend and behind the same lock: a run made through
// it can be read with Get, View and Query. RunInline runs it, in the call.
// Give such a run no worker as well: one that a call left waiting or queued is
// open to a worker's claims.
func (b *Backend) Inline() journal.InlineStore { return inlineStore{b} }

// inlineStore takes the Journal and View of the Backend and adds the lock
// of a pass run inline: Begin and Settle are the journal.Store's own.
type inlineStore struct{ *Backend }

// Begin implements journal.RunLock: it takes a run for a pass in this process,
// or for an operator.
func (s inlineStore) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	bg, err := s.store.Begin(ctx, clone(req))
	switch {
	case err != nil || bg.Lease == journal.Lease{}: // nobody has the run by this
	case req.Operator:
		s.meta[req.Run].leaseEnd = s.clock.Now().Add(journal.OperatorLease)
	default: // a pass in this process has no lease that ends, whoever held the run before
		s.meta[req.Run].leaseEnd, s.meta[req.Run].node = time.Time{}, ""
	}
	return clone(bg), err
}

// Reset implements journal.Journal, at the time of the caller, as its Begin and Settle are.
func (s inlineStore) Reset(ctx context.Context, run journal.RunID, lease journal.Lease, req journal.ResetRequest) ([]journal.Change, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reset(ctx, run, lease, req)
}

// Settle implements journal.RunLock: the end of a pass, by the journal's rules
// alone. Limit slots are an engine's. An operator's lease ends with it.
func (s inlineStore) Settle(ctx context.Context, lease journal.Lease, set journal.Settlement) ([]journal.Change, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cs, err := s.store.Settle(ctx, lease, clone(set))
	if err == nil {
		s.meta[set.Run].leaseEnd = time.Time{}
	}
	return clone(cs), err
}

// Forget drops the holds of passes run inline in this process, as a new
// process knows none of them: a run a dead pass left running is then taken
// over by the next Begin (journal.Store.Forget). Tests of a pass that dies
// use it.
func (s inlineStore) Forget() { s.store.Forget() }
