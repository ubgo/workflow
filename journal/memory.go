package journal

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
)

// MemoryJournal keeps runs in this process: the store of a RunInline that was
// given none. A second pass of RunInline of a running run is refused while
// the first lives; any other Begin of it takes it over,
// as another worker does after a lease ran out: the first holder's writes are
// refused. It keeps what JSON makes of a record, as the stores on disk do, so a test
// with it reads what production reads.
type MemoryJournal struct{ *Store }

// NewMemoryJournal returns an empty in-memory journal.
func NewMemoryJournal() *MemoryJournal {
	return &MemoryJournal{Store: NewStore(&memTable{runs: map[RunID]*RunState{}}, StoreOptions{})}
}

// Put implements Journal.
func (m *MemoryJournal) Put(ctx context.Context, run RunID, lease Lease, recs ...Record) error {
	saved := make([]Record, len(recs))
	for i, r := range recs {
		var err error
		if saved[i], err = readRecord(r); err != nil {
			return err
		}
	}
	return m.Store.Put(ctx, run, lease, saved...)
}

// Settle implements RunLock.
func (m *MemoryJournal) Settle(ctx context.Context, lease Lease, set Settlement) ([]Change, error) {
	var err error
	if set.Err, err = readBack(set.Err); err != nil {
		return nil, err
	}
	if set.BodyErr, err = readBack(set.BodyErr); err != nil {
		return nil, err
	}
	return m.Store.Settle(ctx, lease, set)
}

// Deliver implements InlineStore.
func (m *MemoryJournal) Deliver(ctx context.Context, run RunID, sig Record) ([]Change, error) {
	saved, err := readRecord(sig)
	if err != nil {
		return nil, err
	}
	return m.Store.Deliver(ctx, run, saved)
}

// readRecord is readBack for a record. JSON keeps bytes as they are, and they may be
// megabytes, so its payloads pass by.
func readRecord(r Record) (Record, error) {
	canon, in, out := r.Canon, r.Input, r.Output
	r.Canon, r.Input, r.Output = nil, nil, nil
	r, err := readBack(r)
	r.Canon, r.Input, r.Output = canon, in, out
	return r, err
}

// readBack is v after it was written as JSON and read.
func readBack[T any](v T) (out T, err error) {
	b, err := json.Marshal(v)
	if err == nil {
		err = json.Unmarshal(b, &out)
	}
	if err != nil {
		return out, fmt.Errorf("workflow: a %T that cannot be saved: %w", v, err)
	}
	return out, nil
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
