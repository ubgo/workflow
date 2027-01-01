package lives

import (
	"time"

	"github.com/ubgo/workflow/internal/overtime"
)

// apart is how far the clock of a host is from that of the store: much more than the calls of a
// life take, and little enough that nobody waits for it long.
const apart = 300 * time.Millisecond

const otherClock = "a host whose clock is apart from that of the store"

// hostClock is the clock of the host that runs a pass now.
type hostClock struct {
	*overtime.Store
	off time.Duration
}

// Now is what the host takes for the time.
func (c hostClock) Now() time.Time { return c.Store.Now().Add(c.off) }

// host is the clock of the next host. Each pass may be on another one, which is ahead of the store,
// behind it, or right.
func (m *wordLife) host() hostClock {
	off := []time.Duration{0, apart, -apart}[m.hosts.Intn(3)]
	if off != 0 {
		m.count[otherClock]++
	}
	return hostClock{m.over, off}
}
