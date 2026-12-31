package journal

// Kind is what a record saved.
type Kind string

const (
	KindDo     Kind = "do"     // an action
	KindRun    Kind = "run"    // a function of the flow, with no action
	KindCall   Kind = "call"   // one child run and its result
	KindSpawn  Kind = "spawn"  // a group of child runs; done once they are started
	KindSleep  Kind = "sleep"  // a time to wait until
	KindWait   Kind = "wait"   // one signal
	KindSelect Kind = "select" // the first of several signals, or a timeout
	KindEvent  Kind = "event"  // a line in the history: it runs nothing
	KindSignal Kind = "signal" // a kept signal
	KindBody   Kind = "body"   // never saved: a job's whole body, as one try
)

// Status is where one record is. Runs have their own type, RunStatus, so one
// never compiles where the other is asked for.
type Status string

const (
	StatusRunning Status = "running" // the work started: it may or may not have happened
	StatusRetry   Status = "retry"   // a try failed, or was taken back before it began; the next one is due at WakeAt
	StatusSnooze  Status = "snooze"  // the call asked to be tried again at WakeAt
	StatusWaiting Status = "waiting" // a sleep, a wait or a child that is not over
	StatusDone    Status = "done"    // it has its answer, the timeout of a Wait included
	StatusFailed  Status = "failed"  // for good: only a reset runs the call again
)

// RunStatus is where a run is. The root package names it RunStatus too.
type RunStatus string

const (
	RunQueued    RunStatus = "queued"    // due, no pass running
	RunRunning   RunStatus = "running"   // a pass holds it
	RunWaiting   RunStatus = "waiting"   // parked until a time or a signal
	RunDone      RunStatus = "done"      // ended with a result
	RunFailed    RunStatus = "failed"    // the body returned an error; an operator may resume or reset it
	RunChanged   RunStatus = "changed"   // the code does not fit the history; as failed
	RunCancelled RunStatus = "cancelled" // ended by a cancel
	RunContinued RunStatus = "continued" // a generation ended, and the run goes on: as an Observer sees it, and an ended generation in history.All
)

// Ended reports whether a run in this status is over for good. A failed or
// changed run is not: it can be resumed or reset.
func (s RunStatus) Ended() bool { return s == RunDone || s == RunCancelled }

// Stopped reports whether no pass runs a run in this status until a person
// acts: it ended, failed or changed.
func (s RunStatus) Stopped() bool { return s.Ended() || s == RunFailed || s == RunChanged }

// Takes reports whether a body of version v that upgrades from upgradeFrom
// (0: none) may run a run pinned to pin.
func Takes(pin, v, upgradeFrom int) bool {
	return pin == v || (upgradeFrom > 0 && upgradeFrom <= pin && pin < v)
}

// NextPin is the pin of the next ContinueAsNew generation of a run pinned to
// pin: the target version when it is newer and its body declared
// ContinueFrom(continueFrom) covering pin, else pin. A generation never moves
// to an older version.
func NextPin(pin, target, continueFrom int) int {
	if target > pin && continueFrom > 0 && continueFrom <= pin {
		return target
	}
	return pin
}
