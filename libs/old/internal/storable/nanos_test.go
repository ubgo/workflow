package storable

import (
	"math"
	"testing"
	"time"
)

// TestNanosKeepsTheOrderOfTimes: a time that does not fit in 64 bits of nanoseconds is
// the first or the last one that does, never one on the other side of now.
func TestNanosKeepsTheOrderOfTimes(t *testing.T) {
	last := int64(math.MaxInt64 - 1)
	for _, c := range []struct {
		at   time.Time
		want int64
	}{
		{time.Time{}, 0},
		{time.Date(1, 1, 2, 0, 0, 0, 0, time.UTC), math.MinInt64},
		{time.Unix(0, -1), -1},
		{time.Unix(12, 34), 12_000_000_034},
		{time.Unix(0, last), last},
		{time.Unix(0, math.MaxInt64), last},
		{time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC), last},
		{time.Unix(0, 0).Add(math.MaxInt64).Add(time.Hour), last},
	} {
		if got := Nanos(c.at); got != c.want {
			t.Errorf("Nanos(%v) = %d, want %d", c.at, got, c.want)
		}
	}
}

// TestLaterStopsAtTheLastTime: a lease of centuries ends at the last time that a column
// holds, never before it began.
func TestLaterStopsAtTheLastTime(t *testing.T) {
	last := int64(math.MaxInt64 - 1)
	for _, c := range []struct {
		now  int64
		d    time.Duration
		want int64
	}{
		{100, 0, 100},
		{100, 7, 107},
		{last - 7, 7, last},
		{last - 7, 8, last},
		{100, math.MaxInt64, last},
		{0, math.MaxInt64, last},
		{-100, 7, -93},
		{last, math.MaxInt64, last},
	} {
		if got := Later(c.now, c.d); got != c.want {
			t.Errorf("Later(%d, %d) = %d, want %d", c.now, c.d, got, c.want)
		}
	}
}
