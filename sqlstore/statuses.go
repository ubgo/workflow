package sqlstore

import (
	"strings"

	"github.com/ubgo/workflow/journal"
)

// unendedStatuses are the statuses of a run that has not ended (not done,
// not cancelled): the runs Versions counts. Named, not negated, so the read
// is ranges of the index (status, flow, pin), never a walk of every ended
// run (6.9).
var unendedStatuses = "('" + strings.Join(unended, "', '") + "')"

var unended = []string{string(journal.RunCreated), string(journal.RunQueued), string(journal.RunRunning), string(journal.RunWaiting), string(journal.RunFailed), string(journal.RunChanged)}

// liveStatuses are the statuses of a run that is not stopped: the runs a
// pause writes. A stopped run's paused column is stale until it is live
// again.
var liveStatuses = "('" + string(journal.RunCreated) + "', '" + string(journal.RunQueued) + "', '" +
	string(journal.RunRunning) + "', '" + string(journal.RunWaiting) + "')"
