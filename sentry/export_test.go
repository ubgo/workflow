package sentry

// QueueLen is how many failures wait on r's queue, for tests.
func QueueLen(r *Reporter) int { return len(r.queue) }

// Running reports whether a Start of r runs, for tests.
func Running(r *Reporter) bool { return r.running.Load() }

// MaxEnds is how many run ends a Reporter remembers, for tests.
const MaxEnds = maxEnds

// EndsSize is how many run ends r remembers and how many runs its index
// holds, for tests.
func EndsSize(r *Reporter) (ends, runs int) {
	r.qmu.Lock()
	defer r.qmu.Unlock()
	return r.ends.size()
}
