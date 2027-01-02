package sqlstore

import (
	"testing"
	"time"
)

// TestDueByAReadingJustTaken: a run due at a time just read from the
// database counts as due at once, though the estimate of the database's
// clock (now) runs behind that reading on purpose; and now never runs ahead
// of the earliest the database's time can be.
func TestDueByAReadingJustTaken(t *testing.T) {
	var c dbClock
	half := 3 * time.Millisecond
	sent := time.Now().Add(-2 * half) // the read was sent a round trip ago and just answered
	read := time.Unix(1_800_000_000, 0).UTC()
	c.record(read, sent, half)
	if !c.dueBy(nanos(read)) {
		t.Fatalf("a run due at the reading just taken is not due by the clock: latest %v, reading %v", c.latest(), read)
	}
	// The reading was taken somewhere in the round trip that just ended, so
	// the database's time is now between read and read plus the round trip.
	if !c.dueBy(nanos(read.Add(2 * half))) {
		t.Fatalf("a run due a round trip after the reading is not due: latest %v", c.latest())
	}
	if now := c.now(); now.After(read) {
		t.Fatalf("now %v runs ahead of the earliest the database's time can be, %v", now, read)
	}
	if c.dueBy(nanos(read.Add(time.Minute))) {
		t.Fatal("a run due a minute after the reading counts as due")
	}
}
