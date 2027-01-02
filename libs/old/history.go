package workflow

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/ubgo/workflow/journal"
)

// maxMaxRecords is the most records a run may be allowed: a position's count
// keeps five digits, as the key lengths assume.
const maxMaxRecords = 99_999

// history is what a pass knows of its run's saved records and kept signals: which
// of them the body's calls reached so far, and the place each call has among
// them. It decides nothing about the run and halts nothing.
//
// The pass's lock (pass.mu) guards every field but limits, which never change.
// Each method is called with it held, except load, which runs before the pass
// has a second goroutine.
type history struct {
	limits    journal.Limits
	recs      map[string]journal.Record
	pending   map[string]bool // saved records not reached yet
	reached   map[string]bool
	order     []string // the reached keys, first to last
	bytes     int64    // of saved results
	seq       int64    // of the latest record, as this pass counts them
	signals   []keptSignal
	counts    map[string]int  // uses of each id
	equal     map[string]int  // equal requests per kind, id and input
	branchIDs map[string]bool // ids used inside a branch
	items     map[string]bool // the identities of every Spawn item this attempt has
}

// keptSignal is a kept signal as the pass sees it.
type keptSignal struct {
	rec   journal.Record
	taken bool
}

// newHistory is an empty history with the host's limits, or the default ones.
func newHistory(limits journal.Limits) history {
	if limits.Records <= 0 {
		limits.Records = journal.DefaultMaxRecords
	}
	limits.Records = min(limits.Records, maxMaxRecords)
	if limits.Bytes <= 0 {
		limits.Bytes = journal.DefaultMaxBytes
	}
	return history{
		limits:    limits,
		recs:      map[string]journal.Record{},
		pending:   map[string]bool{},
		reached:   map[string]bool{},
		counts:    map[string]int{},
		equal:     map[string]int{},
		branchIDs: map[string]bool{},
		items:     map[string]bool{},
	}
}

// load takes in what the run saved, and returns the key of the first call that
// made its body a flow, "" for none.
func (h *history) load(saved []journal.Record) (flowCall string) {
	took := map[string]bool{}
	for _, r := range saved {
		if r.Took != "" {
			took[r.Took] = true
		}
	}
	for _, r := range saved {
		if r.Kind == journal.KindSignal {
			h.addSignal(r, took[r.Key])
			continue
		}
		h.recs[r.Key] = r
		h.seq = max(h.seq, r.Seq)
		h.pending[r.Key] = true
		h.bytes += int64(len(r.Output))
		if r.RunsOrWaits() && flowCall == "" {
			flowCall = r.Key
		}
	}
	return flowCall
}

// add takes in a record the pass just saved. The store numbers records in the
// order they are put, and so does this.
func (h *history) add(r journal.Record) {
	old := h.recs[r.Key]
	h.bytes += int64(len(r.Output) - len(old.Output))
	if r.Seq = old.Seq; r.Seq == 0 {
		h.seq++
		r.Seq = h.seq
	}
	h.recs[r.Key] = r
}

// position counts a call and gives it its key: its id, and how often the pass
// used that before. equal is how many calls with the same content came before
// it (content names the kind, the id and the input; "" for a call with no
// input). ok is false, and nothing is counted, for an id that may not repeat: a
// Run's, or one used inside a Go branch.
func (h *history) position(c call, branch bool, content string) (key string, equal int, ok bool) {
	n := h.counts[c.id]
	if n > 0 && (c.kind == journal.KindRun || branch || h.branchIDs[c.id]) {
		return "", 0, false
	}
	h.counts[c.id]++
	h.branchIDs[c.id] = h.branchIDs[c.id] || branch
	if content != "" {
		equal = h.equal[content]
		h.equal[content]++
	}
	return positionKey(c.id, n), equal, true
}

// reach marks a record reached, and reports whether it was the last one that
// was not.
func (h *history) reach(key string) (last bool) {
	if !h.reached[key] {
		h.reached[key] = true
		h.order = append(h.order, key)
	}
	if !h.pending[key] {
		return false
	}
	delete(h.pending, key)
	return len(h.pending) == 0
}

// isAllReached reports whether every saved record was reached: only then is a
// call with no record one the run has not made yet.
func (h *history) isAllReached() bool { return len(h.pending) == 0 }

// The pause after which a run that left a branch behind comes back, when nothing else makes
// it due sooner.
const (
	minLeftPause = time.Minute
	maxLeftPause = time.Hour
)

// comesBack is when a run that left a branch behind is due at the latest: after a pause as long as
// the time since something last happened in it, within the two bounds. So the pauses of a
// branch that stays blocked double by themselves, and nothing needs to be saved for it.
func (h *history) comesBack(now time.Time) time.Time {
	var last time.Time
	for _, r := range h.recs {
		for _, t := range []time.Time{r.Started, r.Ended, r.WakeAt} {
			if t.After(last) && !t.After(now) {
				last = t
			}
		}
	}
	pause := minLeftPause
	if !last.IsZero() {
		pause = min(max(now.Sub(last), minLeftPause), maxLeftPause)
	}
	return now.Add(pause)
}

// unreachedError names the earliest saved record the pass did not reach.
func (h *history) unreachedError(what string) error {
	var first journal.Record
	for k := range h.pending {
		if r := h.recs[k]; first.Key == "" || r.Seq < first.Seq {
			first = r
		}
	}
	return fmt.Errorf("%w: %s saved call %s was not reached (%s)", ErrChanged, what, first.Key, howToBump)
}

// isFull reports whether the history is at its limit.
func (h *history) isFull() bool {
	return len(h.recs) >= h.limits.Records || h.bytes >= h.limits.Bytes
}

// hasWork reports whether a call that runs or waits is saved.
func (h *history) hasWork() bool {
	for _, r := range h.recs {
		if r.RunsOrWaits() {
			return true
		}
	}
	return false
}

// hasMade reports whether this attempt made an owed call again: as a call of its own,
// or as an item of a Spawn. The call whose key is but does not count.
func (h *history) hasMade(o journal.OwedCall, but string) bool {
	if o.Kind == journal.KindSpawn {
		return h.items[o.Request]
	}
	for _, r := range h.recs {
		if r.Key != but && isMadeBy(o, r) {
			return true
		}
	}
	return false
}

// addSignal adds a kept signal, in the store's order. Only its number says that: the time
// of a signal is read before its write has the run, so of two that meet, the one kept later
// may have the earlier time.
func (h *history) addSignal(r journal.Record, taken bool) {
	h.signals = append(h.signals, keptSignal{rec: r, taken: taken})
	slices.SortStableFunc(h.signals, func(a, b keptSignal) int { return cmp.Compare(a.rec.Seq, b.rec.Seq) })
}

// takeSignal marks and returns the first kept signal of any of the sources, kept
// before the deadline and, in the store's order, after the record with the number after (0:
// whenever). That order and not the times tells which of two came first: the wait has the
// time of its host, whose clock may be ahead of the store's or behind it.
func (h *history) takeSignal(sources []source, deadline time.Time, after int64) (journal.Record, bool) {
	for i := range h.signals {
		s := &h.signals[i]
		if s.taken || !slices.ContainsFunc(sources, func(x source) bool { return x.name == s.rec.ID }) {
			continue
		}
		if !s.rec.Offered && (!deadline.IsZero() && !s.rec.At.Before(deadline) || s.rec.Seq <= after) {
			continue
		}
		s.taken = true
		return s.rec, true
	}
	return journal.Record{}, false
}

// asksAnew reports whether saving r asks for an effect that the saved record of the call,
// old, did not ask for: the call is new, or its request is, or a new release took back what
// its action promised. It only looked, and has an effect now, or it sent its key, and does
// not now.
func asksAnew(old journal.Record, made bool, r journal.Record) bool {
	switch {
	case r.ReadOnly || r.NoEffect:
		return false
	case !made && r.Kind == journal.KindRun, r.Request != "" && old.Request != r.Request:
		return true
	}
	return made && (old.OnlyLooks() || old.Keyed && !r.Keyed)
}

// put saves a record under the pass's lease and shows it to the observer.
func (p *pass) put(r journal.Record) error {
	if err := p.hostPanicked(); err != nil {
		return err
	}
	if p.req.Replay { // the code needs more than the history holds
		return p.halt(&journal.ReplayEnd{Key: r.Key, Kind: r.Kind})
	}
	if r.Codec == "" {
		r.Codec = p.codec.Name()
	}
	p.mu.Lock()
	if p.closed.Load() {
		p.mu.Unlock()
		return p.halt(journal.ErrLeaseLost)
	}
	if old, made := p.history.recs[r.Key]; asksAnew(old, made, r) {
		if err := p.checkOwed(r.Key, r.Compensates, r); err != nil {
			p.mu.Unlock()
			return p.halt(fmt.Errorf("%w: %w", ErrChanged, err))
		}
	}
	err := p.req.Journal.Put(p.store, p.req.Run, p.req.Lease, r)
	if err == nil {
		r.Input = nil
		p.history.add(r)
	}
	p.mu.Unlock()
	if err != nil {
		if errors.Is(err, journal.ErrLeaseLost) && !errors.Is(err, journal.ErrWithdrawn) { // a withdrawn signal leaves the pass its lease
			p.isLost.Store(true)
		}
		return p.halt(asStoreError(err))
	}
	if p.req.Observe != nil {
		r.Canon = nil
		p.req.Observe(Observed{
			Run:        p.req.Run,
			Pass:       p.req.Pass,
			Flow:       p.flow,
			Version:    p.version,
			Instance:   p.run.Instance,
			Generation: p.run.Generation,
			Attempt:    p.run.Attempt,
			Record:     r,
		})
		return p.hostPanicked()
	}
	return nil
}
