// Command ratelimit calls a slow upstream no faster than it allows. It is the
// code of docs/libraries/ratelimit.md.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/lib/ratelimit"
	"github.com/ubgo/workflow/sqlstore"
	_ "modernc.org/sqlite" // registers the driver "sqlite"
)

// Upstream is the API of another company. It prints when each request came.
type Upstream struct {
	w     io.Writer
	clk   clock.Clock
	begin time.Time
	limit *ratelimit.Limit // set: each try asks it first
	busy  int              // how many requests it answers with "busy"
}

func (*Upstream) Name() string { return "products.push" }
func (*Upstream) Keyed() bool  { return true }

// snippet:inside
// Run implements workflow.Action. Every try asks the bucket first.
func (u *Upstream) Run(ctx context.Context, product string) (string, error) {
	if u.limit != nil {
		if err := u.limit.TakeOrSnooze(ctx, "acme", 1); err != nil {
			return "", err // not now: the call comes back when there is room
		}
	}
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("products.push: called outside a flow, so there is no key")
	}
	return u.push(key, product)
}

// snippet:end

// push stands for the request, whose key a real upstream remembers.
func (u *Upstream) push(_, product string) (string, error) {
	at := u.clk.Now().Sub(u.begin)
	if u.busy > 0 {
		u.busy--
		fmt.Fprintf(u.w, "+%s %s: busy\n", at, product)
		return "", fmt.Errorf("the upstream is busy")
	}
	fmt.Fprintf(u.w, "+%s %s\n", at, product)
	return "ok", nil
}

var products = []string{"lamp", "chair", "table", "clock", "mirror"}

func newClock() *clock.Fake { return clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)) }

func inFlow(ctx context.Context, w io.Writer) error {
	clk := newClock()
	upstream := &Upstream{w: w, clk: clk, begin: clk.Now()}
	// snippet:limit
	// Two at once, and one more each second.
	spec := ratelimit.BucketSpec{Capacity: 2, LeakPerSecond: 1}
	limit, err := ratelimit.New(&ratelimit.MemoryBuckets{}, spec, ratelimit.WithClock(clk))
	if err != nil {
		return err
	}
	// snippet:end
	// snippet:take
	push := workflow.Define("products.push", func(ctx workflow.Ctx, shop string) (int, error) {
		for _, p := range products {
			if err := ratelimit.Hold(ctx, "room", limit, shop, 1); err != nil {
				return 0, err
			}
			if _, err := workflow.Do(ctx, "push", upstream, p); err != nil {
				return 0, err
			}
		}
		return len(products), nil
	})
	// snippet:end
	_, err = workflow.RunInline(ctx, push, "acme", workflow.Clock(clk))
	return err
}

func inAction(ctx context.Context, w io.Writer) error {
	clk := newClock()
	limit, err := ratelimit.New(nil, ratelimit.BucketSpec{Capacity: 1, LeakPerSecond: 0.1}, ratelimit.WithClock(clk))
	if err != nil {
		return err
	}
	upstream := &Upstream{w: w, clk: clk, begin: clk.Now(), limit: limit, busy: 2}
	push := workflow.Define("product.push", func(ctx workflow.Ctx, p string) (string, error) {
		return workflow.Do(ctx, "push", upstream, p, workflow.Retry(workflow.RetryPolicy{Attempts: 3, Initial: time.Second}))
	})
	_, err = workflow.RunInline(ctx, push, "lamp", workflow.Clock(clk))
	return err
}

// snippet:shared
// shared keeps the buckets in the database, for every process on it. They leak
// by the database's clock, so the time ratelimit gives is not needed.
type shared struct{ b *sqlstore.Buckets }

func (s shared) Take(ctx context.Context, key string, spec ratelimit.BucketSpec, cost float64, _ time.Time) (time.Duration, error) {
	return s.b.Take(ctx, key, spec.Capacity, spec.LeakPerSecond, cost)
}

func (s shared) Reserve(ctx context.Context, key string, spec ratelimit.BucketSpec, cost float64, _ time.Time) (time.Duration, error) {
	return s.b.Reserve(ctx, key, spec.Capacity, spec.LeakPerSecond, cost)
}

func (s shared) Observe(ctx context.Context, key string, spec ratelimit.BucketSpec, level float64, _ time.Time) error {
	return s.b.Observe(ctx, key, spec.Capacity, spec.LeakPerSecond, level)
}

// snippet:end

// twoProcesses opens one file twice, as two processes do, and takes three
// times from a bucket for two.
func twoProcesses(ctx context.Context, w io.Writer) error {
	dir, err := os.MkdirTemp("", "ratelimit")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	var limits []*ratelimit.Limit
	for range 2 {
		db, err := sql.Open("sqlite", filepath.Join(dir, "shop.db")+"?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)")
		if err != nil {
			return err
		}
		defer db.Close()
		store, err := sqlstore.Open(db, sqlite.Dialect{})
		if err != nil {
			return err
		}
		if err := store.Migrate(ctx); err != nil {
			return err
		}
		// snippet:shared-limit
		limit, err := ratelimit.New(shared{store.Buckets()}, ratelimit.BucketSpec{Capacity: 2, LeakPerSecond: 0.001})
		// snippet:end
		if err != nil {
			return err
		}
		limits = append(limits, limit)
	}
	for i, l := range []*ratelimit.Limit{limits[0], limits[1], limits[0]} {
		wait, err := l.TryTake(ctx, "acme", 1)
		if err != nil {
			return err
		}
		fmt.Fprintf(w, "request %d: must wait: %v\n", i+1, wait > 0)
	}
	return nil
}

func run(ctx context.Context, w io.Writer) error {
	for _, part := range []func(context.Context, io.Writer) error{inFlow, inAction, twoProcesses} {
		if err := part(ctx, w); err != nil {
			return err
		}
	}
	return nil
}

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
}
