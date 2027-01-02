package contracttest

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// slowStore needs a time for each write that comes once it is slow, and gives it up when
// its ctx ends, as a database driver does. The time is real: RunInline holds a mutex while
// it saves, and the clock of a synctest bubble stands still for who waits at a mutex.
type slowStore struct {
	journal.InlineStore
	isSlow atomic.Bool
	takes  time.Duration
	on     string        // the one call that is slow
	let    chan struct{} // closed when the test gives up
}

func (s *slowStore) wait(ctx context.Context, what string) error {
	if !s.isSlow.Load() || what != s.on {
		return nil
	}
	select {
	case <-time.After(s.takes):
		return nil
	case <-s.let:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *slowStore) Put(ctx context.Context, run workflow.RunID, l journal.Lease, recs ...journal.Record) error {
	if err := s.wait(ctx, "Put"); err != nil {
		return err
	}
	return s.InlineStore.Put(ctx, run, l, recs...)
}

func (s *slowStore) Settle(ctx context.Context, l journal.Lease, set journal.Settlement) ([]journal.Change, error) {
	if err := s.wait(ctx, "Settle"); err != nil {
		return nil, err
	}
	return s.InlineStore.Settle(ctx, l, set)
}

// slowCodec is the same for a codec that asks a key service for what a call returned.
type slowCodec struct {
	workflow.Codec
	s *slowStore
}

func (c slowCodec) Name() string { return "slow" }

func (c slowCodec) Marshal(ctx context.Context, i journal.CodecInfo, v any) ([]byte, error) {
	if i.Payload == journal.PayloadOutput {
		if err := c.s.wait(ctx, "Marshal"); err != nil {
			return nil, err
		}
	}
	return c.Codec.Marshal(ctx, i, v)
}

// Once its ctx has ended, RunInline waits ten seconds more for a call of its store or its
// codec, and no longer. One that answers in that time loses nothing: the run ends well if that
// was its last call. While its ctx lives RunInline waits as long as they take.
func TestRunInlineLeavesASilentStore(t *testing.T) {
	const (
		ever  = time.Hour
		brief = 2 * time.Second
		long  = 12 * time.Second // more than who has stopped gets
		most  = time.Minute      // for a RunInline that returns at all
	)
	for _, c := range []struct {
		name  string
		on    string
		takes time.Duration
		stops bool // the caller stops while the call is at work
		saved bool // the call is done for the next RunInline
	}{
		{"the save of a call", "Put", ever, true, false},
		{"the end of the run", "Settle", ever, true, true},
		{"the codec", "Marshal", ever, true, false},
		{"a slow save is waited for", "Put", brief, true, true},
		{"a slow end is waited for", "Settle", brief, true, true},
		{"nobody stops it", "Put", long, false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			st := &slowStore{takes: c.takes, on: c.on, let: make(chan struct{})}
			mem := journal.NewMemoryJournal()
			st.InlineStore = mem
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			charges := 0
			fl := workflow.Define("slow", func(ctx workflow.Ctx, _ string) (string, error) {
				return workflow.Run(ctx, "charge", func(context.Context) (string, error) {
					if charges++; charges == 1 {
						st.isSlow.Store(true)
						if c.stops {
							stop()
						}
					}
					return "paid", nil
				})
			})
			over := make(chan error, 1)
			go func() {
				_, err := workflow.RunInline(ctx, fl, "ann", workflow.Store(journal.WithCodec(st, slowCodec{hostkit.JSON, st})), workflow.RunIDOf("ann"))
				over <- err
			}()
			var err error
			select {
			case err = <-over:
			case <-time.After(most):
				t.Errorf("RunInline has not returned %v after its caller stopped", most)
				close(st.let)
				err = <-over
			}
			if c.takes == ever && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) || c.takes != ever && err != nil {
				t.Fatalf("RunInline says %v", err)
			}
			v, err := mem.View(t.Context(), "ann")
			if err != nil {
				t.Fatal(err)
			}
			saved := len(v.Records) == 1 && v.Records[0].Status == journal.StatusDone
			if saved != c.saved {
				t.Errorf("the call was saved: %v, want %v: %+v", saved, c.saved, v.Records)
			}
		})
	}
}
