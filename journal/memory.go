package journal

import (
	"context"
	"sync"
)

// MemoryJournal keeps runs in this process: the store of a RunInline that was
// given none. A second pass of RunInline of a running run is refused while
// the first lives (design question 40); any other Begin of it takes it over,
// as another worker does after a lease ran out: the first holder's writes are
// refused.
type MemoryJournal struct{ *Store }

// NewMemoryJournal returns an empty in-memory journal.
func NewMemoryJournal() *MemoryJournal {
	return &MemoryJournal{Store: NewStore(&memTable{runs: map[RunID]*RunState{}}, StoreOptions{})}
}

type memTable struct {
	mu   sync.Mutex
	runs map[RunID]*RunState
}

func (m *memTable) Update(ctx context.Context, fn func(Tx) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return fn(m)
}

func (m *memTable) Run(id RunID) (*RunState, error) { return m.runs[id], nil }

func (m *memTable) Create(st *RunState) error {
	m.runs[st.Run] = st
	return nil
}
