package sentry

// QueueSize is how many failures wait to be sent, for tests.
const QueueSize = queueSize

// QueueLen is how many failures wait on r's queue, for tests.
func QueueLen(r *Reporter) int { return len(r.queue) }
