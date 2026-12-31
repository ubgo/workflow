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
// the database: the place for the levels of lib/ratelimit. A backend never
// imports a library, so its methods take the bucket's capacity and leak as
// numbers, and an adapter of a few lines makes it a ratelimit.BucketStore
// (docs/libraries/ratelimit.md has it).
//
// Each call is one transaction that locks the bucket's row, so a check and
// its add are one step for all processes. A bucket leaks by the store's own
// clock, read in that transaction (the database's, or WithClock's), so two
// workers whose clocks are apart never decide a leak, and its time never moves
// backwards.
//
// A capacity or a leak that is not above zero and finite, and a cost or a level
// that is not a number, is ErrInvalid.
type Buckets struct{ s *Store }

// Buckets returns the store's bucket store. Migrate creates its table.
func (s *Store) Buckets() *Buckets { return &Buckets{s: s} }

// validBucket checks a bucket's size, and the cost or level a call gives.
func validBucket(capacity, leak, units float64) error {
	if !(capacity > 0) || !(leak > 0) || math.IsInf(capacity, 0) || math.IsInf(leak, 0) {
		return fmt.Errorf("%w: a bucket needs a positive, finite capacity and leak (got %v, %v)", ErrInvalid, capacity, leak)
	}
	if math.IsNaN(units) {
		return fmt.Errorf("%w: a bucket's cost or level is not a number", ErrInvalid)
	}
	return nil
}

// Take adds cost to key's level and returns zero when the level stays at
// most capacity; otherwise it adds nothing (the leak up to now is still
// kept) and returns how long the bucket takes to drain the excess, rounded
// up to the nanosecond.
func (b *Buckets) Take(ctx context.Context, key string, capacity, leakPerSecond, cost float64) (time.Duration, error) {
	if err := validBucket(capacity, leakPerSecond, cost); err != nil {
		return 0, err
	}
	var wait time.Duration
	err := b.s.inTxKeyed(ctx, func(_ context.Context, x *sqlTx) error {
		wait = 0
		l, err := x.leakedBucket(key, leakPerSecond)
		if err != nil {
			return err
		}
		if over := l.level + cost - capacity; over > 0 {
			wait = waitOver(over, leakPerSecond, l.at, l.now)
		} else {
			l.level += cost
		}
		return x.writeBucket(key, l)
	})
	return wait, err
}

// Reserve adds cost to key's level always, even past capacity, and returns
// how long until the reserved units fit: zero when they fit now. It is the
// next slot of a queue: callers that reserve one after another, in any
// process, get due times in the order their writes took the row's lock, and no
// reservation is lost or counted twice.
func (b *Buckets) Reserve(ctx context.Context, key string, capacity, leakPerSecond, cost float64) (time.Duration, error) {
	if err := validBucket(capacity, leakPerSecond, cost); err != nil {
		return 0, err
	}
	var wait time.Duration
	err := b.s.inTxKeyed(ctx, func(_ context.Context, x *sqlTx) error {
		l, err := x.leakedBucket(key, leakPerSecond)
		if err != nil {
			return err
		}
		l.level += cost
		wait = waitOver(l.level-capacity, leakPerSecond, l.at, l.now)
		return x.writeBucket(key, l)
	})
	return wait, err
}

// bucketLevel is a bucket's row in a transaction.
type bucketLevel struct {
	level float64
	at    time.Time // the time of the level, never earlier than it was
	now   time.Time // the transaction's time
	found bool      // the row is there
}

// leakedBucket locks key's row and returns its level leaked up to the
// transaction's time.
func (x *sqlTx) leakedBucket(key string, leak float64) (bucketLevel, error) {
	level, was, found, err := x.lockBucket(key)
	if err != nil {
		return bucketLevel{}, err
	}
	now, err := x.now()
	if err != nil {
		return bucketLevel{}, err
	}
	return bucketLevel{level: drained(level, was, leak, now), at: laterTime(was, now), now: now, found: found}, nil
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

// Observe takes in what the upstream reported for key, clamped to
// 0..capacity. A reading may raise the level and never lowers it, the rule of
// every ratelimit.BucketStore: the level holds reservations whose calls the
// upstream has not seen yet, below capacity too, and a lower reading would
// free slots already promised.
func (b *Buckets) Observe(ctx context.Context, key string, capacity, leakPerSecond, level float64) error {
	if err := validBucket(capacity, leakPerSecond, level); err != nil {
		return err
	}
	return b.s.inTxKeyed(ctx, func(_ context.Context, x *sqlTx) error {
		l, err := x.leakedBucket(key, leakPerSecond)
		if err != nil {
			return err
		}
		l.level = max(l.level, min(level, capacity))
		return x.writeBucket(key, l)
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
func (x *sqlTx) writeBucket(key string, l bucketLevel) error {
	s := x.s
	q := "UPDATE " + s.name(tblBuckets) + " SET level = ?, at = ? WHERE key_hash = ?"
	args := []any{l.level, l.at.UnixNano(), hashKey(key)}
	if !l.found {
		q = "INSERT INTO " + s.name(tblBuckets) + " (level, at, key_hash, bkey) VALUES (?, ?, ?, ?)"
		args = append(args, key)
	}
	_, err := x.tx.ExecContext(x.ctx, s.sql(q), args...)
	return err
}
