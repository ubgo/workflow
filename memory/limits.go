package memory

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// limitRow is one limit key's cap.
type limitRow struct {
	max engine.Limit
	set bool // a cap was stored: by SetLimit, a MaxOf answer, or the first admission
}

// SetLimit implements engine.Limiter.
func (b *Backend) SetLimit(_ context.Context, key string, l engine.Limit) error {
	if !l.Valid() {
		return fmt.Errorf("%w: limit %q: not a valid Limit", journal.ErrMisuse, key)
	}
	return b.locked(func() error {
		b.limits[key] = &limitRow{max: l, set: true}
		return nil
	})
}

// holders counts the runs that hold a key's slot now. A failed, changed or
// ended run holds nothing, whatever it held.
func (b *Backend) holders(key string) int {
	n := 0
	for id, m := range b.meta {
		if m.held[key] && b.holding(id) {
			n++
		}
	}
	return n
}

func (b *Backend) holding(id workflow.RunID) bool {
	st := b.runs[id]
	return st != nil && !st.Status.Stopped()
}

// full reports whether a key has no free slot, with outside more holders
// than this backend's own: the HeldOutside count the refusal was made
// under, which only the run's RecheckAt reads again.
func (b *Backend) full(key string, outside int) bool {
	row := b.limits[key]
	if row == nil || !row.set {
		return false
	}
	n, capped := row.max.N()
	return capped && b.holders(key)+outside >= n
}

// Admit implements engine.Limiter.
func (b *Backend) Admit(ctx context.Context, a engine.Admission) (bool, []journal.Change, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.runs[a.Run]
	if st == nil || !leased(st, a.Lease) {
		return false, nil, journal.ErrLeaseLost
	}
	m := b.meta[a.Run]
	keys := append(slices.Clone(a.Keys), m.reserved...)
	m.limits = keys
	for k := range m.held { // a key the run no longer names is given back
		if !slices.ContainsFunc(keys, func(l journal.LimitKey) bool { return l.Key == k }) {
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
		if capped && b.holders(k.Key)+a.Outside[k.Key] >= n {
			// full: the run goes back queued, no try counted, and the claim
			// passes over it until a slot of the key is given back
			cs, err := b.store.Settle(ctx, a.Lease, journal.Settlement{Run: a.Run, Abandon: true, Now: b.clock.Now()})
			if err != nil {
				return false, nil, err
			}
			m.leaseEnd, m.blocked, m.recheck, m.outside = time.Time{}, k.Key, a.RecheckAt, a.Outside[k.Key]
			return false, cs, nil
		}
	}
	if m.held == nil {
		m.held = map[string]bool{}
	}
	for _, k := range keys {
		m.held[k.Key] = true
	}
	return true, nil, nil
}

// capFor writes a key's cap before room is checked: the MaxOf answer, else
// the stored cap, else the LimitBy maximum on the key's first admission.
func (b *Backend) capFor(k journal.LimitKey, answers map[string]engine.Limit) {
	if l, ok := answers[k.Key]; ok && l.Valid() {
		b.limits[k.Key] = &limitRow{max: l, set: true}
		return
	}
	if row := b.limits[k.Key]; row != nil && row.set {
		return
	}
	b.limits[k.Key] = &limitRow{max: engine.Max(k.Max), set: true}
}

// Holding implements engine.Limiter: the runs that name the key and are
// queued, running or waiting with its slot, for SkipWhenFull. It is the
// engine's pre-check; Create judges SkipWhenFull again under its lock.
func (b *Backend) Holding(_ context.Context, key string) (int, engine.Limit, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n, l := b.holdingLocked(key)
	return n, l, nil
}

// skipWhenFull refuses a new run, in Create's write, when a SkipWhenFull
// key it names is full: its queued, running and holding runs fill the
// stored cap, else the LimitBy maximum. Starts racing for one free slot
// make one run.
func (b *Backend) skipWhenFull(keys []journal.LimitKey) error {
	for _, k := range keys {
		if !k.SkipWhenFull {
			continue
		}
		n, l := b.holdingLocked(k.Key)
		if !l.Valid() {
			l = engine.Max(k.Max)
		}
		if c, capped := l.N(); capped && n >= c {
			return fmt.Errorf("%w: %s holds %d of %d", workflow.ErrSkipped, k.Key, n, c)
		}
	}
	return nil
}

// holdingLocked counts a key's queued, running and holding runs and reads
// its stored cap, the zero Limit when none is stored; b.mu is held.
func (b *Backend) holdingLocked(key string) (int, engine.Limit) {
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
		return n, engine.Limit{} // no cap stored yet
	}
	return n, row.max
}

// release gives back a run's slots: every one, or with parked only those
// whose limit lets go while the run waits.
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
	}
}
