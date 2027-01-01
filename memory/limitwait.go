package memory

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Who may have a free slot of a limit key. The rules are listed in
// engine/backend/limit.go: package sqlstore has the same ones, in SQL.

// waiters returns a function that says what the full key a run waits for does
// to it. waits: the claim passes over the run, since the key offers it no free
// slot and its time to ask again has not come. asks: since when it may ask
// again, once that time has come.
func (b *Backend) waiters(offers keyOffers, now time.Time) func(workflow.RunID) (waits bool, asks time.Time) {
	return func(id workflow.RunID) (bool, time.Time) {
		m := b.meta[id]
		if m.blocked == "" || offers(m.blocked)[id] {
			return false, time.Time{}
		}
		return !m.mayAskAgain(now), m.recheck
	}
}

// keyOffers are the offers of a limit key.
type keyOffers func(key string) map[workflow.RunID]bool

// offersAt works out the offers of a key once, at the first question, however many runs wait
// for it or are taken for it, and finds the users of all keys in one walk over the runs. So it
// is good for one call under one lock: another walk for each key or each run would hold the
// lock for a time that goes with their number times that of all runs.
//
// The offers stay good while a claim takes runs: one that is taken has its slot promised and
// leaves the line, so the others keep theirs. A run that ends, or is taken without an offer,
// may make room for one more, which the next claim sees.
func (b *Backend) offersAt(now time.Time) keyOffers {
	users := sync.OnceValue(b.usersByKey)
	known := map[string]map[workflow.RunID]bool{}
	return func(key string) map[workflow.RunID]bool {
		o, ok := known[key]
		if !ok {
			o = b.offers(key, users()[key], now)
			known[key] = o
		}
		return o
	}
}

// usersByKey are the runs that hold, wait for or were offered each limit key.
func (b *Backend) usersByKey() map[string][]workflow.RunID {
	users := map[string][]workflow.RunID{}
	for id, m := range b.meta {
		for _, key := range m.keysInUse() {
			users[key] = append(users[key], id)
		}
	}
	return users
}

// usersOf are the users of one key, for a call that asks about no other.
func (b *Backend) usersOf(key string) (users []workflow.RunID) {
	for id, m := range b.meta {
		if m.held[key] || m.blocked == key || m.offered == key {
			users = append(users, id)
		}
	}
	return users
}

// keysInUse are the keys that the run holds, waits for or was offered, each once.
func (m *meta) keysInUse() []string {
	if len(m.held) == 0 && m.blocked == "" && m.offered == "" {
		return nil
	}
	keys := slices.Collect(maps.Keys(m.held))
	for _, key := range []string{m.blocked, m.offered} {
		if key != "" && !slices.Contains(keys, key) {
			keys = append(keys, key)
		}
	}
	return keys
}

// offers are the runs waiting for a key that its free slots are for: in each
// claimGroup (so waiters no worker serves hide no other) the first ones, by
// priority and then due time, as many as the key has free slots, less the runs
// of that group a claim took for one and whose admission has not come yet. One
// more would be claimed only to be refused. A key without a cap has room for all. users are
// the runs that use the key, or may.
func (b *Backend) offers(key string, users []workflow.RunID, now time.Time) map[workflow.RunID]bool {
	if key == "" {
		return nil
	}
	n, capped := 0, false
	if row := b.limits[key]; row != nil && row.set {
		n, capped = row.max.N()
	}
	held := b.holders(key, users)
	waiting := map[claimGroup][]*journal.RunState{}
	taken := map[claimGroup]int{}
	for _, id := range users {
		st, m := b.runs[id], b.meta[id]
		switch {
		case st == nil:
		case st.Status == journal.RunRunning && m.offered == key:
			taken[b.groupOf(st)]++
		case m.blocked == key && b.claimable(st, now):
			g := b.groupOf(st)
			waiting[g] = append(waiting[g], st)
		}
	}
	out := map[workflow.RunID]bool{}
	for g, sts := range waiting {
		slices.SortFunc(sts, b.claimOrder)
		for i, st := range sts {
			if !capped || i < n-held-taken[g] && held+b.meta[st.Run].outside < n {
				out[st.Run] = true
			}
		}
	}
	return out
}

// claimGroup names the runs one worker can claim alike: a worker that may take
// one of them may take each. Priority is not in it, since it only orders them.
type claimGroup struct {
	flow  string
	pin   int
	queue string
	needs string // what a worker must hold (needsOf), quoted
}

// groupOf is the claimGroup of a run.
func (b *Backend) groupOf(st *journal.RunState) claimGroup {
	return claimGroup{
		flow:  st.Flow,
		pin:   st.Pin,
		queue: b.meta[st.Run].queue,
		needs: fmt.Sprintf("%q", needsOf(st)),
	}
}

// claimOrder compares two runs that wait for one key as the claim takes them:
// the higher priority, then the earlier due time, then the one made first.
func (b *Backend) claimOrder(x, y *journal.RunState) int {
	mx, my := b.meta[x.Run], b.meta[y.Run]
	return cmp.Or(cmp.Compare(my.priority, mx.priority), x.DueAt.Compare(y.DueAt), cmp.Compare(mx.seq, my.seq))
}

// refusedHolder reports whether any run that holds a slot of the key was
// itself refused for another key and waits. A run refused for such a key gives
// back every slot it holds: the last refusal that would close a circle of runs
// that wait for each other always meets one, so no circle closes. Any holder,
// not all: with a cap above 1 a circle runs through one of several. A holder
// that sleeps is not refused; the question comes when it wakes.
func (b *Backend) refusedHolder(key string) bool {
	for id, m := range b.meta {
		if m.held[key] && m.blocked != "" && b.runs[id].Status == journal.RunQueued {
			return true
		}
	}
	return false
}

// waitToo makes the runs beside a refused one wait for the same full key too,
// when they would be refused for it as well: those of its claimGroup and
// priority, where the next claim looks. So a long backlog of one key does not
// go through the claim run by run before a run of another key gets there. A
// run that holds a slot is left alone: only its own admission says what it
// gives back. So is one refused for another key, which a free slot of that key
// may have just made due, and one whose noted keys may be others now
// (keysStillHold). Each waits until its own timeout is over at the latest, not
// until that of the refused run.
func (b *Backend) waitToo(a backend.Admission, key string, run *journal.RunState, refused *meta, offers map[workflow.RunID]bool) {
	now := b.clock.Now()
	group := b.groupOf(run)
	for id, m := range b.meta {
		st := b.runs[id]
		if m == refused || m.priority != refused.priority || !namesKey(m.limits, key) || !keysStillHold(m, st) {
			continue
		}
		if !b.freeToWait(st, key, now) || b.groupOf(st) != group {
			continue
		}
		if m.blocked == key && !offers[id] && !m.mayAskAgain(now) {
			continue // it waits already
		}
		m.blocked, m.recheck, m.outside = key, a.AskAgainAt(st.TimeoutFrom), refused.outside
	}
}

// keysStillHold reports whether the limit keys noted of a run are still those it
// names: its version and its generation are the ones the keys were worked out for.
func keysStillHold(m *meta, st *journal.RunState) bool {
	return m.namedPin == st.Pin && m.namedGen == st.Generation
}

// freeToWait reports whether a run can be made to wait for the key without an
// admission of its own: the next claim could take it, it holds no slot, and no
// other key refused it.
func (b *Backend) freeToWait(st *journal.RunState, key string, now time.Time) bool {
	m := b.meta[st.Run]
	return st.Status == journal.RunQueued &&
		len(m.held) == 0 &&
		(m.blocked == "" || m.blocked == key) &&
		b.claimable(st, now)
}

// mayAskAgain reports whether the time a refused run may ask for its key again,
// full or not, has come. A run without such a time waits for a free slot.
func (m *meta) mayAskAgain(now time.Time) bool {
	return !m.recheck.IsZero() && !now.Before(m.recheck)
}

// unblock forgets the full key the run's last admission was refused for: what
// the run names may have changed since, and only an admission can say.
func (m *meta) unblock() { m.blocked, m.recheck, m.outside = "", time.Time{}, 0 }

// Waiters implements backend.Limiter: the first waiting run of each of up to n
// full keys. The keys come in text order, from the one after after; "" starts
// at the first.
func (b *Backend) Waiters(_ context.Context, after string, n int) ([]backend.RunRow, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n = backend.UpTo(n)
	first := map[string]*journal.RunState{}
	for id, m := range b.meta {
		st := b.runs[id]
		if m.blocked <= after || st.Status != journal.RunQueued {
			continue
		}
		if old := first[m.blocked]; old == nil || b.claimOrder(st, old) < 0 {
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
