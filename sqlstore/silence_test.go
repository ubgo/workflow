package sqlstore

import (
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
