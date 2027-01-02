package engine

import "time"

// againFirst is the pause after the first failure of something the loop finds again at each
// wake; each further failure doubles it.
const againFirst = 100 * time.Millisecond

// again is the pause before something that failed is tried once more. Without it a busy worker
// would try at each start, signal and end of a pass: that floods the log and a service that
// is down. Real time, since a test's clock may stand still. The zero value is no failure.
type again struct {
	err   error // of the last try; nil: it did not fail
	tries int   // in a row
	until time.Time
	wait  time.Duration
	asked uint64 // Worker.asked at the last try: a call of Idle since then ends the pause
}

// waits reports whether it is too early for another try.
func (a *again) waits(asked uint64) bool {
	return a.err != nil && a.asked == asked && time.Now().Before(a.until)
}

// failed notes a try that failed. longest bounds the pause.
func (a *again) failed(err error, longest time.Duration, asked uint64) {
	a.wait = min(max(2*a.wait, againFirst), longest)
	a.err, a.tries, a.asked = err, a.tries+1, asked
	a.until = time.Now().Add(a.wait)
}

// lookAfter makes the loop look again after d, also when nobody wakes it.
func (w *Worker) lookAfter(d time.Duration) { time.AfterFunc(d, w.freed.notify) }
