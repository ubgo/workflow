package storable

import (
	"math"
	"time"
)

// firstNanos and lastNanos are the first and the last time that Nanos answers, in 1677
// and in 2262. The nanosecond after the last is left out: a store may give the highest
// number a meaning of its own, as sqlstore does.
var (
	firstNanos = time.Unix(0, math.MinInt64)
	lastNanos  = time.Unix(0, math.MaxInt64-1)
)

// Nanos is t as an integer column holds it: Unix nanoseconds, 0 for the zero time. A
// time that does not fit is the first or the last one that does, so a run that is to
// start in the year 9999 does not start now.
func Nanos(t time.Time) int64 {
	switch {
	case t.IsZero():
		return 0
	case t.Before(firstNanos):
		return firstNanos.UnixNano()
	case t.After(lastNanos):
		return lastNanos.UnixNano()
	}
	return t.UnixNano()
}

// Later is d after now, both in nanoseconds as Nanos has them: the last time that fits,
// when it would be after that. d is not below 0.
func Later(now int64, d time.Duration) int64 {
	last := lastNanos.UnixNano()
	if now > last-int64(d) {
		return last
	}
	return now + int64(d)
}
