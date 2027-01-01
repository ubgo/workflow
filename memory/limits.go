package memory

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// limitRow is one limit key's cap.
type limitRow struct {
	max  backend.Limit
	set  bool // a cap was stored: by SetLimit, a MaxOf answer, or an admission
	from capFrom
}

// capFrom is who chose a cap.
type capFrom int

const (
	capByPerson capFrom = iota // SetLimit: it stays until the next SetLimit or MaxOf answer
	capByCode                  // LimitBy: the next admission or start with SkipWhenFull replaces it
	capByMaxOf                 // it stays like one of SetLimit, but each admission asks again
)

// SetLimit implements backend.Limiter: it stores a key's cap, which counts
// from the next admission and stays until another call or a MaxOf answer. A
// slot that is taken is not taken back. The zero Limit is ErrMisuse.
func (b *Backend) SetLimit(_ context.Context, key string, l backend.Limit) error {
	if !l.Valid() {
		return fmt.Errorf("%w: limit %q: not a valid Limit", journal.ErrMisuse, key)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.limits[key] = &limitRow{max: l, set: true, from: capByPerson}
	return nil
}

// capFor writes a key's cap before room is checked: the MaxOf answer, else the
// cap SetLimit or an earlier answer stored, else this admission's LimitBy
// maximum, also over the one an earlier admission wrote: a release that
// changes LimitBy(1, ...) to LimitBy(5, ...) means it.
func (b *Backend) capFor(k journal.LimitKey, answers map[string]backend.Limit) {
	if l, ok := answers[k.Key]; ok && l.Valid() {
		b.limits[k.Key] = &limitRow{max: l, set: true, from: capByMaxOf}
		return
	}
	if row := b.limits[k.Key]; row != nil && row.set && row.from != capByCode {
		return
	}
	b.limits[k.Key] = &limitRow{max: backend.MaxRuns(k.Max), set: true, from: capByCode}
}

// Admit implements backend.Limiter: it takes a slot of each key for a claimed
// run, all or none. false means a key was full: the run is queued again by the
// same write, waits for that key, and its lease is over, so the caller settles
// nothing. ErrLeaseLost: the pass no longer has the run.
func (b *Backend) Admit(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.runs[a.Run]
	if st == nil || !b.inPass(st, a.Lease) {
		return false, nil, journal.ErrLeaseLost
	}
	if namesKey(a.Keys, "") { // a run refused for it would wait for no limit, and be claimed again at once, for ever
		return false, nil, hostkit.CheckLimitKey("")
	}
	m := b.meta[a.Run]
	if a.Pin != 0 && a.Pin != st.Pin { // moved since its claim: the keys are of the body it left
		m.offered = ""
		cs, err := b.unadmitted(ctx, a)
		return false, cs, err
	}
	keys := append(clone(a.Keys), m.reserved...)
	m.limits, m.namedPin, m.namedGen = keys, st.Pin, st.Generation
	for k := range m.held { // a key the run no longer names is given back
		if !namesKey(keys, k) {
			delete(m.held, k)
		}
	}
	for _, k := range keys {
		b.capFor(k, a.Max)
	}
	for _, k := range keys {
		if m.held[k.Key] {
			continue
		}
		row := b.limits[k.Key]
		n, capped := row.max.N()
		if !capped {
			continue
		}
		users := b.usersOf(k.Key)
		if b.holders(k.Key, users)+a.Outside[k.Key] >= n {
			// full: the run goes back queued, no try counted, and the claim
			// passes over it until a slot of the key is given back
			giveAll := b.refusedHolder(k.Key)
			offers := b.offers(k.Key, users, b.clock.Now())
			cs, err := b.unadmitted(ctx, a)
			if err != nil {
				return false, nil, err
			}
			m.offered = ""
			m.blocked = k.Key
			m.recheck = a.AskAgainAt(st.TimeoutFrom)
			m.outside = a.Outside[k.Key]
			if giveAll {
				clear(m.held)
			}
			b.waitToo(a, k.Key, st, m, offers)
			return false, cs, nil
		}
	}
	m.offered = ""
	if m.held == nil {
		m.held = map[string]bool{}
	}
	for _, k := range keys {
		m.held[k.Key] = true
	}
	return true, nil, nil
}

// unadmitted gives a claimed run back to the queue, with no try counted (b.mu held).
func (b *Backend) unadmitted(ctx context.Context, a backend.Admission) ([]journal.Change, error) {
	cs, err := b.store.Settle(ctx, a.Lease, journal.Settlement{Run: a.Run, Abandon: true, Unbegun: true, Now: b.clock.Now()})
	if err != nil {
		return nil, err
	}
	b.meta[a.Run].leaseEnd = time.Time{}
	return clone(cs), nil
}

// namesKey reports whether the key is one of keys.
func namesKey(keys []journal.LimitKey, key string) bool {
	return slices.ContainsFunc(keys, func(l journal.LimitKey) bool { return l.Key == key })
}

// release gives back a run's slots: every one, or with parked only those
// whose limit lets go while the run waits. A run that gave back every slot
// starts over at its next admission, so it waits for no key either.
func (b *Backend) release(id workflow.RunID, parked bool) {
	m := b.meta[id]
	if m == nil {
		return
	}
	for _, k := range m.limits {
		if !parked || k.ReleaseWhileWaiting {
			delete(m.held, k.Key)
		}
	}
	if !parked {
		clear(m.held)
		m.unblock()
	}
}

// holders counts the users of a key that hold a slot of it now. A stopped run holds
// none: the write that stopped it took them (update).
func (b *Backend) holders(key string, users []workflow.RunID) int {
	n := 0
	for _, id := range users {
		if m := b.meta[id]; m != nil && m.held[key] {
			n++
		}
	}
	return n
}

// Holding implements backend.Limiter: how many runs name the key and are
// queued, running or waiting with its slot, and the key's stored cap, not
// Valid when there is none. It is a reading for a person: by the time it is
// read a run may have come or gone, and Create alone judges a start.
func (b *Backend) Holding(_ context.Context, key string) (int, backend.Limit, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n, l := b.holding(key)
	return n, l, nil
}

// holding counts a key's queued, running and holding runs and reads
// its stored cap, the zero Limit when none is stored.
func (b *Backend) holding(key string) (int, backend.Limit) {
	n := 0
	for id, m := range b.meta {
		st := b.runs[id]
		if st == nil || st.Status.Stopped() {
			continue
		}
		for _, k := range m.limits {
			if k.Key != key {
				continue
			}
			if m.held[key] || st.Status == journal.RunQueued || st.Status == journal.RunRunning {
				n++
			}
		}
	}
	row := b.limits[key]
	if row == nil || !row.set {
		return n, backend.Limit{} // no cap stored yet
	}
	return n, row.max
}

// Holders implements backend.Limiter: up to n runs that hold a slot of the
// key, by run id, and how many there are in all.
func (b *Backend) Holders(_ context.Context, key string, n int) ([]backend.RunRow, int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n = backend.UpTo(n)
	var out []backend.RunRow
	total := 0
	for _, id := range b.sortedIDs() {
		if !b.meta[id].held[key] {
			continue
		}
		total++
		if len(out) < n {
			out = append(out, b.row(b.runs[id]))
		}
	}
	return out, total, nil
}

// skipWhenFull refuses a new run, in Create's write, when a SkipWhenFull
// key it names is full: its queued, running and holding runs fill the cap that
// SetLimit or a MaxOf stored, else the start's own LimitBy maximum. An answer of
// MaxOf refuses no start of a key without such runs: only an admission asks again.
// Starts racing for one free slot make one run. Its error is the one of this package the journal has no name
// for: every other comes from journal.
func (b *Backend) skipWhenFull(keys []journal.LimitKey) error {
	for _, k := range keys {
		if !k.SkipWhenFull {
			continue
		}
		n, l := b.holding(k.Key)
		switch row := b.limits[k.Key]; {
		case row == nil || !row.set || row.from == capByCode:
			l = backend.MaxRuns(k.Max)
		case row.from == capByMaxOf && n == 0:
			continue
		}
		if c, capped := l.N(); capped && n >= c {
			return fmt.Errorf("%w: %s holds %d of %d", workflow.ErrSkipped, k.Key, n, c)
		}
	}
	return nil
}

// saveSkipMax saves the LimitBy maximum of a SkipWhenFull start that made its run, as
// an admission does: also over the one that other code brought.
func (b *Backend) saveSkipMax(keys []journal.LimitKey) {
	for _, k := range keys {
		if row := b.limits[k.Key]; !k.SkipWhenFull || row != nil && row.set && row.from != capByCode {
			continue
		}
		if b.undo != nil {
			b.undo.limit(b, k.Key)
		}
		b.limits[k.Key] = &limitRow{max: backend.MaxRuns(k.Max), set: true, from: capByCode}
	}
}
