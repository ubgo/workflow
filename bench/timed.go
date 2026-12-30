//go:build !v02

package main

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
)

// timed is sqlstore's backend with its journal writes, settles and reads of
// a history timed. It answers for every ability of the one it embeds.
type timed struct {
	*sqlstore.Backend
	mu      sync.Mutex
	puts    []time.Duration
	settles []span
	reads   []span
	wire    *atomic.Int64 // bytes received from the database, when a read counts them
}

// span is when a backend call ran.
type span struct {
	run        workflow.RunID
	start, end time.Time
	records    int   // of a read
	bytes      int64 // of a read, on the connection
}

func (s span) took() time.Duration { return s.end.Sub(s.start) }

func (b *timed) Put(ctx context.Context, run workflow.RunID, lease journal.Lease, recs ...journal.Record) error {
	t := time.Now()
	err := b.Backend.Put(ctx, run, lease, recs...)
	d := time.Since(t)
	b.mu.Lock()
	b.puts = append(b.puts, d)
	b.mu.Unlock()
	return err
}

func (b *timed) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	t := time.Now()
	cs, err := b.Backend.Settle(ctx, l, s)
	b.mu.Lock()
	b.settles = append(b.settles, span{run: s.Run, start: t, end: time.Now()})
	b.mu.Unlock()
	return cs, err
}

func (b *timed) Snapshot(ctx context.Context, run workflow.RunID) (journal.Snapshot, error) {
	b.mu.Lock()
	wire := b.wire
	b.mu.Unlock()
	var before, got int64
	if wire != nil {
		before = wire.Load()
	}
	t := time.Now()
	s, err := b.Backend.Snapshot(ctx, run)
	end := time.Now()
	if wire != nil {
		got = wire.Load() - before
	}
	b.mu.Lock()
	b.reads = append(b.reads, span{run: run, start: t, end: end, records: len(s.Records), bytes: got})
	b.mu.Unlock()
	return s, err
}

// fromPostgres makes the reads count what arrives on the store's
// connections. With one run in the database hardly anything else does.
func (b *timed) fromPostgres(wire *atomic.Int64) {
	b.mu.Lock()
	b.wire = wire
	b.mu.Unlock()
}

// lastRead is the latest read of a history.
func (b *timed) lastRead() (span, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.reads) == 0 {
		return span{}, false
	}
	return b.reads[len(b.reads)-1], true
}

// middle is the median of ds, which it sorts.
func middle(ds []time.Duration) time.Duration {
	slices.Sort(ds)
	return percentile(ds, 50)
}
