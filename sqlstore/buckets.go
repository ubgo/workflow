package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"time"
)

// Buckets is a durable store of leaky buckets, shared by every process on
// the database: the store lib/ratelimit's BucketStore names (design 7,
// 16.1 M3). Its methods take the bucket's capacity and leak as numbers, so
// this package does not import the library (a backend never imports a
// library, design 9.3); an adapter of a few lines turns it into a
// ratelimit.BucketStore.
//
// Each call is one transaction that locks the bucket's row, so a check and
// its add are one atomic step across processes. The time a bucket leaks by
// is the store's own, read in that transaction (the database's clock, or
// WithClock's), never the caller's: the now argument keeps the method
// shapes of ratelimit.BucketStore, and two workers whose clocks are apart
// never decide a leak (design 6.5). A bucket's time never moves backwards.
type Buckets struct{ s *Store }

// Buckets returns the store's bucket store; its table is created by
// Migrate.
func (s *Store) Buckets() *Buckets { return &Buckets{s: s} }

func validBucket(capacity, leak float64) error {
	if !(capacity > 0) || !(leak > 0) || math.IsInf(capacity, 0) || math.IsInf(leak, 0) {
		return fmt.Errorf("%w: a bucket needs a positive, finite capacity and leak (got %v, %v)", ErrInvalid, capacity, leak)
	}
	return nil
}

// Take adds cost to key's level and returns zero when the level stays at
// most capacity; otherwise it adds nothing (the leak up to now is still
// kept) and returns how long the bucket takes to drain the excess, rounded
// up to the nanosecond.
func (b *Buckets) Take(ctx context.Context, key string, capacity, leakPerSecond, cost float64, _ time.Time) (time.Duration, error) {
	if err := validBucket(capacity, leakPerSecond); err != nil {
		return 0, err
	}
	if math.IsNaN(cost) {
		return 0, fmt.Errorf("%w: a bucket cost is not a number", ErrInvalid)
	}
	var wait time.Duration
	err := b.s.inTxKeyed(ctx, func(_ context.Context, x *sqlTx) error {
		wait = 0
		n, at, found, now, err := x.leakedBucket(key, leakPerSecond)
		if err != nil {
			return err
		}
		if over := n + cost - capacity; over > 0 {
			wait = waitOver(over, leakPerSecond, at, now)
		} else {
			n += cost
		}
		return x.writeBucket(key, n, at, found)
	})
	return wait, err
}

// Reserve adds cost to key's level always, even past capacity, and returns
// how long until the reserved units fit: zero when they fit now. It is the
// next slot of a queue (GCRA): callers that reserve one after another, in
// any process, get due times in the order their writes took the row's
// lock, and no reservation is lost or counted twice.
func (b *Buckets) Reserve(ctx context.Context, key string, capacity, leakPerSecond, cost float64, _ time.Time) (time.Duration, error) {
	if err := validBucket(capacity, leakPerSecond); err != nil {
		return 0, err
	}
	if math.IsNaN(cost) {
		return 0, fmt.Errorf("%w: a bucket cost is not a number", ErrInvalid)
	}
	var wait time.Duration
	err := b.s.inTxKeyed(ctx, func(_ context.Context, x *sqlTx) error {
		n, at, found, now, err := x.leakedBucket(key, leakPerSecond)
		if err != nil {
			return err
		}
		n += cost
		wait = waitOver(n-capacity, leakPerSecond, at, now)
		return x.writeBucket(key, n, at, found)
	})
	return wait, err
}

// leakedBucket locks key's row and returns its level leaked up to the
// transaction's time, the bucket's time (never earlier than before), and
// that time as read.
func (x *sqlTx) leakedBucket(key string, leak float64) (n float64, at time.Time, found bool, now time.Time, err error) {
	lv, was, found, err := x.lockBucket(key)
	if err != nil {
		return 0, time.Time{}, false, time.Time{}, err
	}
	if now, err = x.now(); err != nil {
		return 0, time.Time{}, false, time.Time{}, err
	}
	return drained(lv, was, leak, now), laterTime(was, now), found, now, nil
}

// waitOver is how long until over units have drained from a bucket whose
// time is at, read at now: zero when nothing is over, rounded up to the
// nanosecond, never a negative or wrapped duration (as ratelimit.WaitFor).
func waitOver(over, leak float64, at, now time.Time) time.Duration {
	if !(over > 0) {
		return 0
	}
	d := math.Ceil(over / leak * float64(time.Second))
	if !(d < math.MaxInt64) {
		return time.Duration(math.MaxInt64)
	}
	w, ahead := time.Duration(max(d, 0)), max(at.Sub(now), 0)
	if w > time.Duration(math.MaxInt64)-ahead {
		return time.Duration(math.MaxInt64)
	}
	return w + ahead
}

// Observe sets key's level to what the upstream reported, clamped to
// 0..capacity, but never frees a slot already promised (design 7, the
// ratelimit row): units above capacity are reservations still pending, each
// due after the ones before it, and they sit on a full bucket, so while the
// leaked level is above capacity a reading changes nothing. Once it is at
// most capacity, nothing is pending and the reading sets the level, lower or
// higher. One transaction that locks the row, on the store's clock.
func (b *Buckets) Observe(ctx context.Context, key string, capacity, leakPerSecond, level float64, _ time.Time) error {
	if err := validBucket(capacity, leakPerSecond); err != nil {
		return err
	}
	if math.IsNaN(level) {
		return fmt.Errorf("%w: a bucket level is not a number", ErrInvalid)
	}
	return b.s.inTxKeyed(ctx, func(_ context.Context, x *sqlTx) error {
		n, at, found, _, err := x.leakedBucket(key, leakPerSecond)
		if err != nil {
			return err
		}
		if !(n > capacity) {
			n = min(max(level, 0), capacity)
		}
		return x.writeBucket(key, n, at, found)
	})
}

// drained is a level at now after leaking since at; a now before at leaks
// nothing.
func drained(n float64, at time.Time, leak float64, now time.Time) float64 {
	if s := now.Sub(at).Seconds(); s > 0 && !at.IsZero() {
		return max(n-s*leak, 0)
	}
	return n
}

func laterTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// lockBucket reads and locks a bucket row.
func (x *sqlTx) lockBucket(key string) (level float64, at time.Time, found bool, err error) {
	s := x.s
	var ns int64
	q := s.sql("SELECT level, at FROM " + s.name(tblBuckets) + " WHERE key_hash = ?" + s.forUpdate())
	err = x.tx.QueryRowContext(x.ctx, q, hashKey(key)).Scan(&level, &ns)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, time.Time{}, false, nil
	}
	if err != nil {
		return 0, time.Time{}, false, err
	}
	return level, time.Unix(0, ns).UTC(), true, nil
}

// writeBucket writes a bucket row. A row two first calls both insert is
// refused by the key, and the call runs again (inTxKeyed).
func (x *sqlTx) writeBucket(key string, level float64, at time.Time, found bool) error {
	s := x.s
	q := "UPDATE " + s.name(tblBuckets) + " SET level = ?, at = ? WHERE key_hash = ?"
	args := []any{level, at.UnixNano(), hashKey(key)}
	if !found {
		q = "INSERT INTO " + s.name(tblBuckets) + " (level, at, key_hash, bkey) VALUES (?, ?, ?, ?)"
		args = append(args, key)
	}
	_, err := x.tx.ExecContext(x.ctx, s.sql(q), args...)
	return err
}
