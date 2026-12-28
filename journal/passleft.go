package journal

// PassLeft is how a pass ended, on the one notice that ends it. Every running
// notice of a pass is followed by exactly one notice with Left set, for the
// same run and attempt; a record notice and a status change made outside a
// pass (a start, an operator's call, a timeout found before the pass) never
// have it.
type PassLeft string

const (
	// PassSettled: the pass wrote how it ended; Status is what it wrote, and
	// Err, Call and Code are set as on any status notice.
	PassSettled PassLeft = "settled"
	// PassGaveBack: the run was handed back unsettled (a codec without its
	// key, a store error that may last, a panic in host code, an Observer
	// that panicked on the running notice); it is due again later.
	PassGaveBack PassLeft = "gave back"
	// PassStopped: the host stopped the pass (its ctx ended); the run was
	// handed back, due now.
	PassStopped PassLeft = "stopped"
	// PassLeaseLost: another pass may hold the run; this one wrote nothing.
	PassLeaseLost PassLeft = "lease lost"
	// PassSettleFailed: the write that ends the pass failed; the run comes
	// back when its lease ends.
	PassSettleFailed PassLeft = "settle failed"
)
