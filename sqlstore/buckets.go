package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/internal/storable"
)

// A call on a bucket is one transaction that locks the bucket's row, so a check and
// its add are one step for all processes. A bucket leaks by the store's own clock,
// read in that transaction (the database's, or WithClock's): two workers whose
// clocks are apart never decide a leak, and the time of a bucket never goes back.
//
// A backend never imports a library, so the methods take a bucket's capacity and
// leak as numbers. An adapter of a few lines makes Buckets a ratelimit.BucketStore:
// docs/libraries/ratelimit.md has it.

// Buckets keeps the levels of leaky buckets in the database, shared by every
// process on it: the place for the rate limits of lib/ratelimit. A capacity or a
// leak that is not above zero and finite, a cost that is negative or infinite, and a
// cost or a level that is not a number, is ErrInvalid, and so is a cost above the
// capacity in Take. A key that is not UTF-8 or has a zero byte is ErrInvalid too.
//
// A row whose bucket has drained is deleted by Backend.Prune, up to an hour later.
type Buckets struct{ s *Store }

// Buckets returns the store's bucket store. Migrate creates its table.
func (s *Store) Buckets() *Buckets { return &Buckets{s: s} }

// validBucket checks a bucket's key and size.
func validBucket(key string, capacity, leak float64) error {
	if err := hostkit.CheckText("a bucket's key", key); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	if !(capacity > 0) || !(leak > 0) || math.IsInf(capacity, 0) || math.IsInf(leak, 0) {
		return fmt.Errorf("%w: a bucket needs a positive, finite capacity and leak (got %v, %v)", ErrInvalid, capacity, leak)
	}
	return nil
}

// validCost checks a bucket's key and size and the cost a call adds. A negative cost would free
// units that others have taken, and an infinite one would never leak away.
func validCost(key string, capacity, leak, cost float64) error {
	if !(cost >= 0) || math.IsInf(cost, 0) {
		return fmt.Errorf("%w: a bucket's cost is a finite number of units, zero or more (got %v)", ErrInvalid, cost)
	}
	return validBucket(key, capacity, leak)
}

// Take adds cost to key's level and returns zero when the level stays within
// capacity. Else it adds nothing and returns how long the bucket takes to drain the
// excess: wait that long and call again. A cost above capacity never fits, so it is
// ErrInvalid. Use Reserve to keep a place in the queue.
func (b *Buckets) Take(ctx context.Context, key string, capacity, leakPerSecond, cost float64) (time.Duration, error) {
	if err := validCost(key, capacity, leakPerSecond, cost); err != nil {
		return 0, err
	}
	if cost > capacity {
		return 0, fmt.Errorf("%w: a cost of %v never fits a bucket of %v", ErrInvalid, cost, capacity)
	}
	var wait time.Duration
	err := b.s.inTxKeyed(ctx, func(x *sqlTx) error {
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
		return x.writeBucket(key, l, leakPerSecond)
	})
	return wait, err
}

// Reserve adds cost to key's level always, even past capacity, and returns how long
// until the reserved units fit: zero when they fit now. Callers in any process get
// their times in the order their writes took the bucket, and no reservation is lost
// or counted twice.
func (b *Buckets) Reserve(ctx context.Context, key string, capacity, leakPerSecond, cost float64) (time.Duration, error) {
	if err := validCost(key, capacity, leakPerSecond, cost); err != nil {
		return 0, err
	}
	var wait time.Duration
	err := b.s.inTxKeyed(ctx, func(x *sqlTx) error {
		l, err := x.leakedBucket(key, leakPerSecond)
		if err != nil {
			return err
		}
		l.level += cost
		wait = waitOver(l.level-capacity, leakPerSecond, l.at, l.now)
		return x.writeBucket(key, l, leakPerSecond)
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

// waitOver is how long until over units have drained from a bucket whose time is at,
// read at now: zero when nothing is over, rounded up to the nanosecond, never a
// negative or wrapped duration. ratelimit.WaitFor is the same rule.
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

// Observe takes in the level the provider reported for key, clamped to 0..capacity.
// A reading may raise the level and never lowers it, the rule of every
// ratelimit.BucketStore: the level holds reservations whose calls the provider has
// not seen yet, and a lower reading would free what is already promised.
func (b *Buckets) Observe(ctx context.Context, key string, capacity, leakPerSecond, level float64) error {
	if err := validBucket(key, capacity, leakPerSecond); err != nil {
		return err
	}
	if math.IsNaN(level) {
		return fmt.Errorf("%w: a bucket's level is not a number", ErrInvalid)
	}
	return b.s.inTxKeyed(ctx, func(x *sqlTx) error {
		l, err := x.leakedBucket(key, leakPerSecond)
		if err != nil {
			return err
		}
		l.level = max(l.level, min(level, capacity))
		return x.writeBucket(key, l, leakPerSecond)
	})
}

// drained is a level at now after leaking since at; a now before at leaks nothing.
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
	var ns int64
	q := "SELECT level, at FROM {buckets} WHERE key_hash = ?" + x.forUpdate()
	err = x.queryRow(q, hashKey(key)).Scan(&level, &ns)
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
func (x *sqlTx) writeBucket(key string, l bucketLevel, leak float64) (err error) {
	level, at, empty, hash := l.level, nanos(l.at), emptyBy(l.level, leak, l.at), hashKey(key)
	if l.found {
		_, err = x.exec("UPDATE {buckets} SET level = ?, at = ?, empty_by = ? WHERE key_hash = ?", level, at, empty, hash)
	} else {
		_, err = x.exec("INSERT INTO {buckets} (level, at, empty_by, key_hash, bkey) VALUES (?, ?, ?, ?, ?)", level, at, empty, hash, key)
	}
	return err
}

// emptyBy is a time by which a bucket with that level at the time at has drained. It is a
// whole hour: an indexed column that seldom changes keeps the writes of a busy bucket cheap.
func emptyBy(level, leak float64, at time.Time) int64 {
	empty := storable.Later(nanos(at), waitOver(level, leak, at, at))
	return storable.Later(empty, time.Hour-1) / int64(time.Hour) * int64(time.Hour)
}

// pruneBuckets deletes the rows of buckets that have drained, those empty for longest
// first: such a bucket is the same as none. One that a call has now is passed over. It goes
// on for a quarter of the time the call has, and not to a number of rows: the answer of a
// Prune counts runs alone, so nobody would call again for the rest.
func (b *Backend) pruneBuckets(ctx context.Context) error {
	spent := func() bool { return false }
	if end, ok := ctx.Deadline(); ok {
		stop := time.Now().Add(time.Until(end) / 4)
		spent = func() bool { return !time.Now().Before(stop) }
	}
	for {
		var empty []string
		err := b.s.inTx(ctx, func(x *sqlTx) error {
			now, err := x.now()
			if err != nil {
				return err
			}
			empty, err = x.strings("SELECT key_hash FROM {buckets} WHERE empty_by <= ? ORDER BY empty_by LIMIT ?"+x.s.skipLocked(), nanos(now), pruneRead)
			if err != nil {
				return err
			}
			return inChunks(empty, func(in string, args []any) error {
				_, err := x.exec("DELETE FROM {buckets} WHERE key_hash IN ("+in+")", args...)
				return err
			})
		})
		if err != nil || len(empty) < pruneRead || spent() {
			return err
		}
	}
}
