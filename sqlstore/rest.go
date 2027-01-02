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
//     same time. A store starts no write that would still be at work at the moment, by how
//     long its writes usually take, or it would take the moment from the app.
//  2. A store that leaves the file free most of the time does not rest.
//  3. A rest holds back writes alone, for restFor and a write's usual time, which counts for
//     restFor at most. A renewal goes on, and so does a write whose ctx ends soon
//     (urgentWithin), such as one near the end of a lease: asked while the store rests, not
//     when it came. One with more time has some left at the end of any rest.
//  4. A clock that jumps brings one rest at most: each moment is judged once, and the length
//     of a rest is measured by the monotonic clock.
//
// The numbers, measured on 2027-01-02 in 10 rounds a case: without rests the longest write of
// an app waited 2.3 to 4.1 s; with one every 1.5 s 1.4 to 1.8 s, and every 1.9 s up to 2.3 s.
// A store that is busy all the time, with no app beside it, took 7 to 9 % longer at 1.5 s,
// and 5 to 7 % at 1.9 s.
const (
	restEvery = 1500 * time.Millisecond
	restFor   = 105 * time.Millisecond // the longest sleep of SQLite's busy handler, and a little
	// restShare: a store rests when its writes took one part in so many of the time since
	// the moment before. Their wait for the lock counts too, or none of many processes
	// that together keep the file busy would rest. It is a small part, so that a load
	// that began just before a moment rests at it.
	restShare    = 16
	urgentWithin = 3 * restFor
)

// rest is when a store on SQLite rests. The gate's lock guards it.
type rest struct {
	now    func() time.Time
	moment int64     // the moment judged last, counted in restEvery since 1970
	from   time.Time // when the last rest began, and how long it is
	length time.Duration
	busy   time.Duration // how long the writes since then took, their wait for the lock included
	writes int           // how many they were
}

// wrote counts a write that took d.
func (r *rest) wrote(d time.Duration) {
	r.busy += d
	r.writes++
}

// endsSoon reports whether a ctx that ends at end, zero for never, has too little time left
// to wait for the end of a rest.
func (r *rest) endsSoon(end time.Time) bool {
	return !end.IsZero() && end.Sub(r.now()) < urgentWithin
}

// left is how long the store has to rest from now on, 0 when it may begin a write.
func (r *rest) left() time.Duration {
	now := r.now()
	if gone := now.Sub(r.from); gone >= 0 && gone < r.length {
		return r.length - gone
	}
	usual := min(r.busy/time.Duration(max(r.writes, 1)), restFor)
	m := now.Add(usual).UnixNano() / int64(restEvery) // the last moment before such a write ends
	if m == r.moment {
		return 0
	}
	isBusy := r.busy >= restEvery/restShare
	r.moment, r.busy, r.writes, r.length = m, 0, 0, 0
	if isBusy {
		r.from, r.length = now, restFor+max(time.Duration(m*int64(restEvery)-now.UnixNano()), 0)
	}
	return r.length
}
