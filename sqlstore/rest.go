package sqlstore

import "time"

// How a write from outside the store gets its turn on a SQLite file.
//
// SQLite has one write lock for a file and no line for it. Who finds it taken sleeps, up
// to 100 ms between two tries, and the writes of a busy store follow each other within a
// fraction of a millisecond: a write of the app's own could wait for as long as the store
// had work. So a store that keeps the file busy rests now and then, for a little longer than
// such a sleep: whoever waits tries in that time, and finds the file free.
//
//  1. The moments are those of the machine's clock, so that all its processes rest at the
//     same time: one that wrote while another rests would take the moment from the app.
//  2. A store that leaves the file free most of the time does not rest.
//  3. A rest holds back writes alone, and for no longer than restFor. A renewal goes on, and
//     so does a write whose ctx ends soon (urgentWithin), such as one near the end of a lease.
//  4. A clock that jumps brings one rest at most: each moment is judged once, and the length
//     of a rest is measured by the monotonic clock.
const (
	restEvery = 1900 * time.Millisecond
	restFor   = 105 * time.Millisecond // the longest sleep of SQLite's busy handler, and a little
	// restShare: a store rests when its writes took one part in so many of the time since
	// the moment before. Their wait for the lock counts too, or none of many processes
	// that together keep the file busy would rest.
	restShare    = 4
	urgentWithin = 3 * restFor
)

// rest is when a store on SQLite rests. The gate's lock guards it.
type rest struct {
	now    func() time.Time
	moment int64         // the moment judged last, counted in restEvery since 1970
	until  time.Time     // when the rest of that moment ends; zero: there is none
	busy   time.Duration // how long this store wrote, or waited for the lock in others' hands, since then
}

// left is how long the store has to rest from now on, 0 when it may write.
func (r *rest) left() time.Duration {
	now := r.now()
	if m := now.UnixNano() / int64(restEvery); m != r.moment {
		isBusy := r.busy >= restEvery/restShare
		r.moment, r.busy, r.until = m, 0, time.Time{}
		if isBusy {
			r.until = now.Add(restFor)
		}
	}
	if r.until.IsZero() {
		return 0
	}
	return max(r.until.Sub(now), 0)
}
