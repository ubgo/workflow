package sqlstore

import (
	"context"
	"errors"
	"testing"
	"time"
)

// A small write may be silent for 10 seconds, a big one longer, and never longer than
// the write may take.
func TestSilenceGrowsWithTheSizeOfAWrite(t *testing.T) {
	for _, c := range []struct {
		size       int
		left, want time.Duration
	}{
		{0, 0, 10 * time.Second},
		{bigWrite - 1, time.Hour, 10 * time.Second},
		{bigWrite, 0, 40 * time.Second},
		{4 * mib, 0, 130 * time.Second},
		{4 * mib, time.Hour, 130 * time.Second},
		{4 * mib, 30 * time.Second, 30 * time.Second},
		{4 * mib, time.Second, 10 * time.Second},
	} {
		if got := silenceFor(c.size, c.left); got != c.want {
			t.Errorf("%d bytes with %v left may be silent for %v, want %v", c.size, c.left, got, c.want)
		}
	}
}

// refusal is an error that Postgres sent.
type refusal string

func (r refusal) Error() string    { return "refused: " + string(r) }
func (r refusal) SQLState() string { return string(r) }

// The size is the reason only when the statement itself used up the time: not after a
// long wait before it, not when it may have waited for a lock, not when the database
// answered with an error of its own, and not when the caller gave up.
func TestTheSizeIsBlamedOnlyForItsOwnTime(t *testing.T) {
	over, lost := context.DeadlineExceeded, errors.New("connection reset")
	for _, c := range []struct {
		what         string
		took, worked time.Duration
		err, ended   error
		mayWait      bool
		want         bool
	}{
		{"it was sent for the whole time", 29 * time.Second, 30 * time.Second, over, over, false, true},
		{"a short time was used up", 3 * time.Second, 3 * time.Second, over, over, false, true},
		{"Postgres cut it as silent", 40 * time.Second, 41 * time.Second, refusal(idleCut), nil, false, true},
		{"the connection ended after a long time", 40 * time.Second, 41 * time.Second, lost, nil, false, true},
		{"the connection ended soon", time.Second, time.Second, lost, nil, false, false},
		{"the row was locked until the last second", time.Second, 30 * time.Second, over, over, false, false},
		{"it may have waited for a key", 29 * time.Second, 30 * time.Second, over, over, true, false},
		{"a deadlock", 20 * time.Second, 21 * time.Second, refusal("40P01"), nil, false, false},
		{"a serialization failure", 20 * time.Second, 21 * time.Second, refusal("40001"), nil, false, false},
		{"a lock timeout", 20 * time.Second, 21 * time.Second, refusal("55P03"), over, false, false},
		{"the caller gave up", 20 * time.Second, 21 * time.Second, context.Canceled, context.Canceled, false, false},
	} {
		e := &bigWriteError{size: 4 * mib, took: c.took, err: c.err, mayWait: c.mayWait}
		if got := e.blamesSize(c.worked, c.ended); got != c.want {
			t.Errorf("%s: blamed %v, want %v", c.what, got, c.want)
		}
	}
}
