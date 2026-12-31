package ratelimit

import (
	"fmt"
	"testing"
	"time"
)

// MemoryBuckets forgets buckets that have drained: 20,000 customers, one a second, leave
// no more than a few thousand. One that still holds something is kept.
func TestMemoryBucketsForgetsEmptyOnes(t *testing.T) {
	var m MemoryBuckets
	at := time.Date(2026, 3, 29, 1, 30, 0, 0, time.UTC)
	spec, slow := BucketSpec{Capacity: 2, LeakPerSecond: 1}, BucketSpec{Capacity: 1, LeakPerSecond: 0.00001}
	if _, err := m.Take(t.Context(), "slow", slow, 1, at); err != nil {
		t.Fatal(err)
	}
	for i := range 20000 {
		at = at.Add(time.Second)
		if _, err := m.Take(t.Context(), fmt.Sprint("customer ", i), spec, 1, at); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(m.buckets); n > 2000 {
		t.Errorf("%d buckets are kept, want at most %d", n, 2000)
	}
	if wait, err := m.Take(t.Context(), "slow", slow, 1, at); err != nil || wait == 0 {
		t.Errorf("the slow bucket waits %v, %v: it was forgotten while it held something", wait, err)
	}
}
