package memory

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// limitRow is one limit key's cap.
type limitRow struct {
	max backend.Limit
	set bool // a cap was stored: by SetLimit, a MaxOf answer, or an admission
	// byCode: the cap is an admission's LimitBy maximum, not one a person or
	// a MaxOf chose, so the next admission's maximum replaces it.
	byCode bool
}

// SetLimit implements backend.Limiter.
func (b *Backend) SetLimit(_ context.Context, key string, l backend.Limit) error {
	if !l.Valid() {
		return fmt.Errorf("%w: limit %q: not a valid Limit", journal.ErrMisuse, key)
	}
	return b.locked(func() error {
		b.limits[key] = &limitRow{max: l, set: true}
		return nil
	})
}

// holders counts the runs that hold a key's slot now. A stopped run holds
// none: the write that stopped it took them (update).
func (b *Backend) holders(key string) int {
	n := 0
	for _, m := range b.meta {
		if m.held[key] {
			n++
		}
	}
	return n
}

// waiters returns the question what the key a run was refused for does to it:
// whether the claim passes over it, since the key offers it no free slot and its
// time to ask again has not come, and, when that time has come, since when it may
// ask. outside is the HeldOutside count of its refusal, which only its RecheckAt
// reads again. The offers of a key are worked out once, however many runs wait for
// it, so the question is good for one call under one lock.
func (b *Backend) waiters(now time.Time) func(workflow.RunID) (waits bool, asks time.Time) {
	offers := map[string]map[workflow.RunID]bool{}
	return func(id workflow.RunID) (bool, time.Time) {
		m := b.meta[id]
		if m.blocked == "" {
			return false, time.Time{}
		}
		if _, ok := offers[m.blocked]; !ok {
			offers[m.blocked] = b.offers(m.blocked, now)
		}
		if offers[m.blocked][id] {
			return false, time.Time{}
		}
		return m.recheck.IsZero() || now.Before(m.recheck), m.recheck
	}
}

// offers are the runs waiting for a key that its free slots are for: in each part
// (the runs one worker can claim alike, so waiters no worker serves hide no other)
// the first ones, by priority and then due time, as many as the key has free
// slots, less the runs of that part a claim took for one and whose admission has
// not come yet. One more would be claimed only to be refused (design 6.8). A key
// without a cap has room for all.
func (b *Backend) offers(key string, now time.Time) map[workflow.RunID]bool {
	if key == "" {
		return nil
	}
	n, capped := 0, false
	if row := b.limits[key]; row != nil && row.set {
		n, capped = row.max.N()
	}
	held := b.holders(key)
	waiting, taken := map[string][]*journal.RunState{}, map[string]int{}
	for id, m := range b.meta {
		st := b.runs[id]
		switch {
		case st == nil:
		case st.Status == journal.RunRunning && m.offered == key:
			taken[b.part(st)]++
		case m.blocked == key && b.runnable(st, now) && !b.paused[backend.PauseTarget{Flow: st.Flow}] && !b.paused[backend.PauseTarget{Queue: m.queue}]:
			waiting[b.part(st)] = append(waiting[b.part(st)], st)
		}
	}
	out := map[workflow.RunID]bool{}
	for part, sts := range waiting {
		slices.SortFunc(sts, func(x, y *journal.RunState) int {
			if b.before(x, y) {
				return -1
			}
			return 1
		})
		for i, st := range sts {
			if !capped || i < n-held-taken[part] && held+b.meta[st.Run].outside < n {
				out[st.Run] = true
			}
		}
	}
	return out
}

// part names the runs one worker can claim alike.
func (b *Backend) part(st *journal.RunState) string {
	return fmt.Sprintf("%q %q %q %d", b.meta[st.Run].queue, slices.Sorted(slices.Values(needsOf(st))), st.Flow, st.Pin)
}

// Admit implements backend.Limiter.
func (b *Backend) Admit(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.runs[a.Run]
	if st == nil || !b.inPass(st, a.Lease) {
		return false, nil, journal.ErrLeaseLost
	}
	m := b.meta[a.Run]
	keys := append(clone(a.Keys), m.reserved...)
	m.limits, m.namedPin, m.namedGen = keys, st.Pin, st.Generation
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
			giveAll, offers := b.refusedHolder(k.Key), b.offers(k.Key, b.clock.Now())
			cs, err := b.store.Settle(ctx, a.Lease, journal.Settlement{Run: a.Run, Abandon: true, Unbegun: true, Now: b.clock.Now()})
			if err != nil {
				return false, nil, err
			}
			m.leaseEnd, m.offered, m.blocked, m.recheck, m.outside = time.Time{}, "", k.Key, a.RecheckAt, a.Outside[k.Key]
			if giveAll {
				clear(m.held)
			}
			b.waitToo(k.Key, st, m, offers)
			return false, clone(cs), nil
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

// refusedHolder reports whether any run that holds a slot of the key was itself
// refused for another key and waits. A run refused for such a key gives back
// every slot it holds (design 6.8): the last refusal that would close a circle
// of runs that wait for each other always meets one, so no circle closes. Any
// holder, not all: with a cap above 1 a circle runs through one of several. A
// holder that sleeps is not refused; the question comes when it wakes.
func (b *Backend) refusedHolder(key string) bool {
	for id, m := range b.meta {
		if m.held[key] && m.blocked != "" && b.runs[id].Status == journal.RunQueued {
			return true
		}
	}
	return false
}

// waitToo makes every run beside the refused one (the same queue, needs, flow,
// version and priority: where the next claim looks) that would be refused for
// the same full key wait for it too, so a long backlog of one key does not go
// through the claim run by run before a run of another key gets there (design 6.8). A run that
// holds a slot is left alone: only its own admission says what it gives back.
// So is one refused for another key, which a free slot of that key may have
// just made due. And so is one whose version or generation changed since
// its keys were noted: they may be others now.
func (b *Backend) waitToo(key string, run *journal.RunState, refused *meta, offers map[workflow.RunID]bool) {
	now := b.clock.Now()
	for id, m := range b.meta {
		st := b.runs[id]
		if st.Flow != run.Flow || st.Pin != run.Pin || m.namedPin != st.Pin || m.namedGen != st.Generation || m.queue != refused.queue || m.priority != refused.priority || !sameNeeds(st, run) {
			continue
		}
		if m == refused || st.Status != journal.RunQueued || len(m.held) > 0 || (m.blocked != "" && m.blocked != key) || !b.runnable(st, now) ||
			b.paused[backend.PauseTarget{Flow: st.Flow}] || b.paused[backend.PauseTarget{Queue: m.queue}] {
			continue
		}
		if slices.ContainsFunc(m.limits, func(l journal.LimitKey) bool { return l.Key == key }) {
			if m.blocked == key && !offers[id] && (m.recheck.IsZero() || now.Before(m.recheck)) {
				continue // it waits already
			}
			m.blocked, m.recheck, m.outside = key, refused.recheck, refused.outside
		}
	}
}

// sameNeeds reports whether the same workers can open two runs: one key hash
// scheme, and given back for the same keys (holds).
func sameNeeds(a, b *journal.RunState) bool {
	return holds(needsOf(a), b) && holds(needsOf(b), a)
}

// needsOf is what a worker must hold to open the run.
func needsOf(st *journal.RunState) []string {
	needs := slices.Clone(st.NeedsKey)
	if scheme, ok := strings.CutPrefix(st.KeyHash, "hmac-sha256/"); ok {
		needs = append(needs, "hash:"+scheme)
	}
	return needs
}

// capFor writes a key's cap before room is checked: the MaxOf answer, else
// the cap SetLimit or an earlier answer stored, else this admission's LimitBy
// maximum, also over the one an earlier admission wrote: a release that
// changes LimitBy(1, ...) to LimitBy(5, ...) means it (design 6.8).
func (b *Backend) capFor(k journal.LimitKey, answers map[string]backend.Limit) {
	if l, ok := answers[k.Key]; ok && l.Valid() {
		b.limits[k.Key] = &limitRow{max: l, set: true}
		return
	}
	if row := b.limits[k.Key]; row != nil && row.set && !row.byCode {
		return
	}
	b.limits[k.Key] = &limitRow{max: backend.MaxRuns(k.Max), set: true, byCode: true}
}

// Holding implements backend.Limiter: the runs that name the key and are
// queued, running or waiting with its slot, for SkipWhenFull. It is the
// engine's pre-check; Create judges SkipWhenFull again under its lock.
func (b *Backend) Holding(_ context.Context, key string) (int, backend.Limit, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n, l := b.holdingLocked(key)
	return n, l, nil
}

// Holders implements backend.Limiter.
func (b *Backend) Holders(_ context.Context, key string, n int) ([]backend.RunRow, int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []backend.RunRow
	total := 0
	for _, id := range b.sortedIDs() {
		if !b.meta[id].held[key] {
			continue
		}
		if total++; len(out) < n {
			out = append(out, b.row(b.runs[id]))
		}
	}
	return out, total, nil
}

// Waiters implements backend.Limiter: the keys in text order.
func (b *Backend) Waiters(_ context.Context, after string, n int) ([]backend.RunRow, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	first := map[string]*journal.RunState{}
	for id, m := range b.meta {
		st := b.runs[id]
		if m.blocked <= after || st.Status != journal.RunQueued {
			continue
		}
		if old := first[m.blocked]; old == nil || b.before(st, old) {
			first[m.blocked] = st
		}
	}
	var out []backend.RunRow
	for _, key := range slices.Sorted(maps.Keys(first)) {
		if len(out) == n {
			break
		}
		out = append(out, b.row(first[key]))
	}
	return out, nil
}

// before is the claim's order of two runs that wait for one key.
func (b *Backend) before(x, y *journal.RunState) bool {
	mx, my := b.meta[x.Run], b.meta[y.Run]
	return cmp.Or(cmp.Compare(my.priority, mx.priority), x.DueAt.Compare(y.DueAt), cmp.Compare(mx.seq, my.seq)) < 0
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
			l = backend.MaxRuns(k.Max)
		}
		if c, capped := l.N(); capped && n >= c {
			return fmt.Errorf("%w: %s holds %d of %d", workflow.ErrSkipped, k.Key, n, c)
		}
	}
	return nil
}

// holdingLocked counts a key's queued, running and holding runs and reads
// its stored cap, the zero Limit when none is stored; b.mu is held.
func (b *Backend) holdingLocked(key string) (int, backend.Limit) {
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

// unblock forgets the full key the run's last admission was refused for: what
// the run names may have changed since, and only an admission can say.
func (m *meta) unblock() { m.blocked, m.recheck, m.outside = "", time.Time{}, 0 }
