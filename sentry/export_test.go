package sentry

// QueueLen is how many failures wait on r's queue, for tests.
func QueueLen(r *Reporter) int { return len(r.queue) }

// Running reports whether a Start of r runs, for tests.
func Running(r *Reporter) bool { return r.running.Load() }
