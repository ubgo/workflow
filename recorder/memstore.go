package recorder

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/ubgo/workflow"
)

// MemoryStore is a Store in this process: for tests, tools and apps that keep
// their history elsewhere through Retention.Archive. Its zero value is not
// usable: call NewMemoryStore.
type MemoryStore struct {
	prune sync.Mutex // one Prune at a time
	mu    sync.Mutex
	runs  map[workflow.RunID]*Run
	calls map[workflow.RunID]map[CallIdentity]*Call
}

// NewMemoryStore returns an empty store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{runs: map[workflow.RunID]*Run{}, calls: map[workflow.RunID]map[CallIdentity]*Call{}}
}

// PutRun implements Store.
func (s *MemoryStore) PutRun(_ context.Context, w RunWrite) error {
	if w.ID == "" {
		return fmt.Errorf("%w: recorder: a run write needs an id", workflow.ErrMisuse)
	}
	w.Run = w.Clone()
	s.mu.Lock()
	defer s.mu.Unlock()
	r := MergeRun(s.runs[w.ID], w)
	s.runs[w.ID] = &r
	return nil
}

// PutCalls implements Store.
func (s *MemoryStore) PutCalls(_ context.Context, run workflow.RunID, calls []Call) error {
	if run == "" {
		return fmt.Errorf("%w: recorder: a call write needs a run id", workflow.ErrMisuse)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.calls[run]
	if m == nil {
		m = map[CallIdentity]*Call{}
		s.calls[run] = m
	}
	if r := s.runs[run]; r != nil && len(calls) > 0 {
		r.Trimmed = false // calls came back: a later prune trims them again
	}
	for _, w := range calls {
		w = w.Clone()
		w.Run = run
		id := w.Identity()
		c := MergeCall(m[id], w)
		m[id] = &c
	}
	return nil
}

// Heads implements Store.
func (s *MemoryStore) Heads(_ context.Context, ids []workflow.RunID) (map[workflow.RunID]Head, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[workflow.RunID]Head, len(ids))
	for _, id := range ids {
		if r, ok := s.runs[id]; ok {
			out[id] = Head{Status: r.Status, Version: r.Version, Instance: r.Instance, Generation: r.Generation, Attempt: r.Attempt,
				At: r.At, Synced: r.Synced}
		}
	}
	return out, nil
}

// Run implements Store.
func (s *MemoryStore) Run(_ context.Context, id workflow.RunID) (Run, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[id]
	if !ok {
		return Run{}, fmt.Errorf("%w: recorder: run %s", workflow.ErrNotFound, id)
	}
	out := r.Clone()
	out.Calls = s.callsOf(id)
	return out, nil
}

// callsOf copies a run's calls, in order. The caller holds mu.
func (s *MemoryStore) callsOf(id workflow.RunID) []Call {
	calls := make([]Call, 0, len(s.calls[id]))
	for _, c := range s.calls[id] {
		calls = append(calls, c.Clone())
	}
	SortCalls(calls)
	return calls
}

// Runs implements Store.
func (s *MemoryStore) Runs(_ context.Context, q Query) (Page, error) {
	limit, err := q.Check()
	if err != nil {
		return Page{}, err
	}
	created, after, _ := DecodeCursor(q.Cursor)
	s.mu.Lock()
	var all []Run
	for _, r := range s.runs {
		if q.Matches(*r) && (q.Cursor == "" || After(*r, created, after)) {
			all = append(all, r.Clone())
		}
	}
	s.mu.Unlock()
	slices.SortFunc(all, func(a, b Run) int {
		if c := b.Created.Compare(a.Created); c != 0 {
			return c
		}
		return cmpDesc(a.ID, b.ID)
	})
	var p Page
	if len(all) > limit {
		all = all[:limit]
		p.Next = EncodeCursor(all[limit-1])
	}
	p.Runs = all
	return p, nil
}

func cmpDesc(a, b workflow.RunID) int {
	switch {
	case a > b:
		return -1
	case a < b:
		return 1
	}
	return 0
}

// Prune implements Store. Prunes take turns, and each stage checks again,
// under the lock, that the run is still due, so a run written meanwhile (its
// calls came back, it ran again) is kept.
func (s *MemoryStore) Prune(ctx context.Context, now time.Time, ret Retention) (PruneResult, error) {
	batch, err := ret.BatchSize()
	if err != nil {
		return PruneResult{}, err
	}
	s.prune.Lock()
	defer s.prune.Unlock()
	res := PruneResult{Orphans: s.orphans(now, ret)}
	for {
		trim, drop := s.due(now, ret, batch)
		if len(trim) == 0 && len(drop) == 0 {
			return res, nil
		}
		res.Trimmed += s.trim(trim, now, ret)
		if len(drop) == 0 {
			continue
		}
		var took []Run
		if ret.Archive != nil {
			runs := s.copies(drop)
			took = s.copies(drop) // its own copy: Archive may change what it is given
			if err := ret.Archive(ctx, runs); err != nil {
				return res, fmt.Errorf("recorder: archive: %w", err)
			}
			res.Archived += len(runs)
		}
		n := s.drop(drop, took, now, ret)
		res.Deleted += n
		if n == 0 { // each changed meanwhile: the next prune's, never a loop on a busy run
			return res, nil
		}
	}
}

// due picks up to batch runs of each stage.
func (s *MemoryStore) due(now time.Time, ret Retention, batch int) (trim, drop []workflow.RunID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, r := range s.runs {
		t, d := ret.Due(*r, now)
		if t { // dropping calls in memory needs no batch
			trim = append(trim, id)
		}
		if d && len(drop) < batch {
			drop = append(drop, id)
		}
	}
	return trim, drop
}

// trim drops the calls of the runs still due for it.
func (s *MemoryStore) trim(ids []workflow.RunID, now time.Time, ret Retention) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, id := range ids {
		if r := s.runs[id]; r != nil {
			if t, _ := ret.Due(*r, now); t {
				delete(s.calls, id)
				r.Trimmed = true
				n++
			}
		}
	}
	return n
}

func (s *MemoryStore) copies(ids []workflow.RunID) []Run {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Run, 0, len(ids))
	for _, id := range ids {
		if r := s.runs[id]; r != nil {
			c := r.Clone()
			c.Calls = s.callsOf(id)
			out = append(out, c)
		}
	}
	return out
}

// drop deletes the runs still due for it. With an Archive, took is what it
// was handed: a run written since stays, to be handed over again.
func (s *MemoryStore) drop(ids []workflow.RunID, took []Run, now time.Time, ret Retention) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, id := range ids {
		if r := s.runs[id]; r != nil {
			if _, d := ret.Due(*r, now); d {
				if ret.Archive != nil && !s.unchanged(id, took) {
					continue
				}
				delete(s.runs, id)
				delete(s.calls, id)
				n++
			}
		}
	}
	return n
}

// unchanged reports whether the run, with its calls, is as Archive took it.
func (s *MemoryStore) unchanged(id workflow.RunID, took []Run) bool {
	now := s.runs[id].Clone()
	now.Calls = s.callsOf(id)
	i := slices.IndexFunc(took, func(r Run) bool { return r.ID == id })
	return i >= 0 && reflect.DeepEqual(took[i], now)
}

// orphans deletes calls of runs the store holds no row for, once their
// latest write is older than the retention's OrphanAge.
func (s *MemoryStore) orphans(now time.Time, ret Retention) int {
	age, ok := ret.OrphanAge()
	if !ok {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for id, m := range s.calls {
		if _, held := s.runs[id]; held {
			continue
		}
		var latest time.Time
		for _, c := range m {
			if c.At.After(latest) {
				latest = c.At
			}
		}
		if now.Sub(latest) >= age {
			n += len(m)
			delete(s.calls, id)
		}
	}
	return n
}

var _ Store = (*MemoryStore)(nil)
