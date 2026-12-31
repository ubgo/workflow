package sqlstore

import (
	"slices"
	"strings"

	"github.com/ubgo/workflow/journal"
)

// Sets of run statuses, to follow IN or NOT IN in a statement. A read that finds
// its runs by an index that starts with the status names the statuses it wants
// (IN): that is one range each. NOT IN is for runs found another way: as the only
// bound of a read it walks every ended run.
const (
	// endedStatuses are of a run that has ended.
	endedStatuses = "('" + string(journal.RunDone) + "', '" + string(journal.RunCancelled) + "')"

	// stoppedStatuses are of a run no worker goes on with: it ended, or it waits
	// for an operator.
	stoppedStatuses = "('" + string(journal.RunDone) + "', '" + string(journal.RunCancelled) + "', '" +
		string(journal.RunFailed) + "', '" + string(journal.RunChanged) + "')"

	// activeStatuses are of a run that is due, or has a worker.
	activeStatuses = "('" + string(journal.RunQueued) + "', '" + string(journal.RunRunning) + "')"

	// liveStatuses are of a run that is not stopped: the runs a pause writes. The
	// paused column of a stopped run is stale until the run is live again.
	liveStatuses = "('" + string(journal.RunCreated) + "', '" + string(journal.RunQueued) + "', '" +
		string(journal.RunRunning) + "', '" + string(journal.RunWaiting) + "')"
)

// unended are the statuses of a run that has not ended.
var unended = []string{
	string(journal.RunCreated),
	string(journal.RunQueued),
	string(journal.RunRunning),
	string(journal.RunWaiting),
	string(journal.RunFailed),
	string(journal.RunChanged),
}

// unendedIdle is unended without the runs that a worker has.
var unendedIdle = slices.DeleteFunc(slices.Clone(unended), func(s string) bool { return s == string(journal.RunRunning) })

// unendedStatuses is unended as a set.
var unendedStatuses = "('" + strings.Join(unended, "', '") + "')"
