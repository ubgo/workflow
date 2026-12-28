package journal_test

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow/journal"
)

// panicTable is a host's table whose write panics once, after the store
// decided what to change (a driver bug at commit).
type panicTable struct {
	journal.Table
	armed atomic.Bool
}

func (p *panicTable) Update(ctx context.Context, fn func(journal.Tx) error) error {
	return p.Table.Update(ctx, func(tx journal.Tx) error {
		err := fn(tx)
		if p.armed.CompareAndSwap(true, false) {
			panic("table bug")
		}
		return err
	})
}

type memTable struct {
	runs map[journal.RunID]*journal.RunState
}

func (m *memTable) Update(_ context.Context, fn func(journal.Tx) error) error { return fn(m) }
func (m *memTable) Run(id journal.RunID) (*journal.RunState, error)           { return m.runs[id], nil }
func (m *memTable) Create(st *journal.RunState) error                         { m.runs[st.Run] = st; return nil }

// An inline Begin whose table panics never leaves the run held by this
// process (design 4.4, "Host code inside a pass"): the panic goes on, and the
// next pass of this process is not refused as a second live pass.
func TestBeginThatPanicsGivesTheHoldBack(t *testing.T) {
	ctx, now := context.Background(), time.Unix(1000, 0)
	tab := &panicTable{Table: &memTable{runs: map[journal.RunID]*journal.RunState{}}}
	st := journal.NewStore(tab, journal.StoreOptions{Now: func() time.Time { return now }})
	req := journal.BeginRequest{Run: "r", Flow: "f", Version: 1, Now: now, Inline: true}
	tab.armed.Store(true)
	func() {
		defer func() {
			if v := recover(); v != "table bug" {
				t.Fatalf("the table's panic was lost: %v", v)
			}
		}()
		_, _ = st.Begin(ctx, req)
	}()
	if _, err := st.Begin(ctx, req); err != nil && strings.Contains(err.Error(), "in this process") {
		t.Fatalf("the run stayed held after the panic: %v", err)
	}
}
