package sqlstore

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
)

// waiting blocks until n transactions wait at the gate.
func (g *gate) waiting(n int) {
	for {
		g.mu.Lock()
		got := 0
		for _, l := range g.lines {
			got += len(l)
		}
		g.mu.Unlock()
		if got == n {
			return
		}
	}
}

func fixedBounds(work, all int) func() (int, int) { return func() (int, int) { return work, all } }

// TestGateOrder: with room for one, renewals go first, then claims and work
// in the order they came; one whose ctx ends leaves its line and takes no
// turn.
func TestGateOrder(t *testing.T) {
	ctx := context.Background()
	g := &gate{bounds: oneWrite}
	if err := g.enter(ctx, laneWork); err != nil {
		t.Fatal(err)
	}
	var (
		mu  sync.Mutex
		got []string
		wg  sync.WaitGroup
	)
	gone, cancel := context.WithCancel(ctx)
	left := make(chan error, 1)
	lanes := map[byte]lane{'w': laneWork, 'c': laneClaim, 'r': laneRenew}
	for i, name := range []string{"w1", "gone", "c1", "w2", "r1", "w3", "r2"} {
		wg.Go(func() {
			if name == "gone" {
				left <- g.enter(gone, laneWork)
				return
			}
			if err := g.enter(ctx, lanes[name[0]]); err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			got = append(got, name)
			mu.Unlock()
			g.leave()
		})
		g.waiting(i + 1)
	}
	cancel()
	if err := <-left; !errors.Is(err, context.Canceled) {
		t.Fatalf("the cancelled transaction got %v", err)
	}
	g.leave()
	wg.Wait()
	if want := []string{"r1", "r2", "w1", "c1", "w2", "w3"}; !slices.Equal(got, want) {
		t.Fatalf("turns %v, want %v", got, want)
	}
	if g.in != 0 {
		t.Fatalf("%d transactions still in with none left", g.in)
	}
}

// TestGateKeepsAReserve: work never takes the last places, however much of it
// waits, so a renewal and a claim go in at once beside it; work goes on when
// other work leaves.
func TestGateKeepsAReserve(t *testing.T) {
	ctx := context.Background()
	g := &gate{bounds: fixedBounds(2, 4)}
	for range 2 {
		if err := g.enter(ctx, laneWork); err != nil {
			t.Fatal(err)
		}
	}
	in := make(chan struct{}, 10)
	for range 10 {
		go func() {
			if g.enter(ctx, laneWork) == nil {
				in <- struct{}{}
			}
		}()
	}
	g.waiting(10)
	for _, l := range []lane{laneClaim, laneRenew} {
		if err := g.enter(ctx, l); err != nil { // would hang if work held the reserve
			t.Fatal(err)
		}
	}
	if len(in) != 0 {
		t.Fatalf("%d work transactions took the reserve", len(in))
	}
	for range 2 {
		g.leave() // the claim and the renewal
	}
	g.waiting(10) // the reserve is free, and still not for work
	for range 10 {
		g.leave()
		<-in
	}
}

// TestGateKeepsARenewalsPlace: claims leave the last place to renewals, however
// many of them wait, since each may wait long for a row in other hands.
func TestGateKeepsARenewalsPlace(t *testing.T) {
	ctx := context.Background()
	g := &gate{bounds: fixedBounds(3, 4)}
	in := make(chan struct{}, 10)
	for range 10 {
		go func() {
			if g.enter(ctx, laneClaim) == nil {
				in <- struct{}{}
			}
		}()
	}
	for range 3 {
		<-in
	}
	g.waiting(7)
	if err := g.enter(ctx, laneRenew); err != nil { // would hang if a claim held the last place
		t.Fatal(err)
	}
	g.leave()
	g.waiting(7)
	for range 10 {
		g.leave()
		if len(in) > 0 {
			<-in
		}
	}
}

// TestGateTurnIsNeverLost: a ctx that ends as the turn comes either takes the
// turn or passes it on, so a place never stays taken.
func TestGateTurnIsNeverLost(t *testing.T) {
	g := &gate{bounds: oneWrite}
	for range 2000 {
		if err := g.enter(context.Background(), laneWork); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		wg.Go(func() {
			if g.enter(ctx, laneRenew) == nil {
				g.leave()
			}
		})
		wg.Go(func() {
			if err := g.enter(context.Background(), laneWork); err != nil {
				t.Error(err)
				return
			}
			g.leave()
		})
		g.waiting(2)
		wg.Go(cancel)
		g.leave()
		wg.Wait()
	}
	if g.in != 0 {
		t.Fatalf("%d places were lost", g.in)
	}
}

// TestPoolBounds: a quarter of the pool, two connections at least, is kept for
// claims and renewals; a pool of two keeps one, and a pool of one or without a
// limit has no reserve.
func TestPoolBounds(t *testing.T) {
	for open, want := range map[int]int{1: 1, 2: 1, 3: 1, 4: 2, 8: 6, 16: 12, 20: 15} {
		if work, all := poolBounds(open, 0); work != want || all != open {
			t.Errorf("a pool of %d: %d for work, %d in all; want %d and %d", open, work, all, want, open)
		}
	}
	if work, all := poolBounds(0, 0); work < 1<<30 || all < 1<<30 {
		t.Errorf("a pool without a limit is bounded: %d, %d", work, all)
	}
	if work, all := poolBounds(4, 1); work != 1 || all != 3 {
		t.Errorf("a pool of 4 whose listener holds one: %d for work, %d in all; want 1 and 3", work, all)
	}
}
