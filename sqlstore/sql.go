package sqlstore

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
	"time"
)

// sql writes a statement for the store's engine: every "?" becomes "$n" on
// Postgres. Statements are fixed text with table names from name(), never
// a value, so no "?" appears inside a literal.
func (s *Store) sql(q string) string {
	if !s.pg() {
		return q
	}
	var b strings.Builder
	n := 0
	for _, r := range q {
		if r == '?' {
			n++
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(n))
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// forUpdate is the row lock a read for change takes: FOR UPDATE on
// Postgres; nothing on SQLite, where the transaction already holds the
// database's write lock (lockWrite).
func (s *Store) forUpdate() string {
	if s.pg() {
		return " FOR UPDATE"
	}
	return ""
}

// nanos is t as stored: Unix nanoseconds, 0 for the zero time.
func nanos(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixNano()
}

// fromNanos is the inverse of nanos.
func fromNanos(n int64) time.Time {
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n).UTC()
}

// hashKey is the sha256 of parts joined by NUL, in hex: a fixed-size name
// for a key of any length.
func hashKey(parts ...string) string {
	h := sha256.New()
	for i, p := range parts {
		if i > 0 {
			h.Write([]byte{0})
		}
		h.Write([]byte(p))
	}
	return hex.EncodeToString(h.Sum(nil))
}

// boolInt is b as a 0 or 1 column.
func boolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// skipLocked is the lock of a read that takes rows no other write holds and
// passes over the rest: FOR UPDATE SKIP LOCKED on Postgres, nothing on SQLite.
func (s *Store) skipLocked() string {
	if s.pg() {
		return " FOR UPDATE SKIP LOCKED"
	}
	return ""
}
