package ratelimit_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/lib/ratelimit"
)

// The shop takes one call every two seconds. Hold gives each call its slot, and
// the run waits for it. The fake clock jumps over the waits.
func ExampleHold() {
	start := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	clk := clock.NewFake(start)
	shop, err := ratelimit.New(nil, ratelimit.BucketSpec{Capacity: 1, LeakPerSecond: 0.5}, ratelimit.WithClock(clk))
	if err != nil {
		log.Fatal(err)
	}

	fetch := workflow.Define("fetch", func(ctx workflow.Ctx, pages []string) (int, error) {
		for _, page := range pages {
			if err := ratelimit.Hold(ctx, "page.limit", shop, "alice's shop", 1); err != nil {
				return 0, err
			}
			_, err := workflow.Run(ctx, "page."+page, func(context.Context) (int, error) {
				fmt.Println(page, "after", clk.Now().Sub(start))
				return len(page), nil
			})
			if err != nil {
				return 0, err
			}
		}
		return len(pages), nil
	})
	pages, err := workflow.RunInline(context.Background(), fetch, []string{"orders", "refunds", "stock"}, workflow.Clock(clk))
	fmt.Println(pages, err)
	// Output:
	// orders after 0s
	// refunds after 2s
	// stock after 4s
	// 3 <nil>
}

// TryTake asks for room and never waits. The answer says how long until there is
// some.
func ExampleLimit_TryTake() {
	clk := clock.NewFake(time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC))
	limit, err := ratelimit.New(nil, ratelimit.BucketSpec{Capacity: 2, LeakPerSecond: 1}, ratelimit.WithClock(clk))
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	for range 3 {
		wait, err := limit.TryTake(ctx, "alice", 1)
		fmt.Println(wait, err)
	}
	clk.Advance(time.Second)
	fmt.Println(limit.TryTake(ctx, "alice", 1))
	// Output:
	// 0s <nil>
	// 0s <nil>
	// 1s <nil>
	// 0s <nil>
}

// The provider allows 30 calls in any minute. A program that always has more to send asks for
// five minutes, with two buckets, and counts the calls of its busiest minute.
func ExampleBucketSpec() {
	for _, spec := range []ratelimit.BucketSpec{
		{Capacity: 5, LeakPerSecond: 25.0 / 60},
		{Capacity: 30, LeakPerSecond: 0.5},
	} {
		clk := clock.NewFake(time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC))
		limit, err := ratelimit.New(nil, spec, ratelimit.WithClock(clk))
		if err != nil {
			log.Fatal(err)
		}
		var calls []time.Time
		for range 5 * 60 {
			for {
				wait, err := limit.TryTake(context.Background(), "provider", 1)
				if err != nil {
					log.Fatal(err)
				}
				if wait > 0 {
					break
				}
				calls = append(calls, clk.Now())
			}
			clk.Advance(time.Second)
		}
		busiest := 0
		for i, first := range calls {
			n := 0
			for _, c := range calls[i:] {
				if c.Sub(first) < time.Minute {
					n++
				}
			}
			busiest = max(busiest, n)
		}
		fmt.Printf("Capacity %v: at most 30 in a minute: %v\n", spec.Capacity, busiest <= 30)
	}
	// Output:
	// Capacity 5: at most 30 in a minute: true
	// Capacity 30: at most 30 in a minute: false
}
