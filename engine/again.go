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
	asked uint64      // Worker.asked at the last try: a call of Idle since then ends the pause
	look  *time.Timer // makes the loop look at the end of the pause; nil: nothing does
}

// waits reports whether it is too early for another try.
func (a *again) waits(asked uint64) bool {
	return a.err != nil && a.asked == asked && time.Now().Before(a.until)
}

// failed notes a try that failed. longest bounds the pause, and look, unless it is nil, is
// called at its end.
func (a *again) failed(err error, longest time.Duration, asked uint64, look func()) {
	a.stop()
	a.wait = min(max(2*a.wait, againFirst), longest)
	a.err, a.tries, a.asked = err, a.tries+1, asked
	a.until = time.Now().Add(a.wait)
	if look != nil {
		a.look = time.AfterFunc(a.wait, look)
	}
}

// stop takes back the look at the end of the pause: an Idle that ended the pause may have
// returned by then, and no look should be under way after it.
func (a *again) stop() {
	if a.look != nil {
		a.look.Stop()
	}
}

// worked notes a try that did not fail.
func (a *again) worked() {
	a.stop()
	*a = again{}
}
