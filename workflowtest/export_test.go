package workflowtest

import "github.com/ubgo/workflow/journal"

// InOrder makes a replay hold its branches back until the body waits for them.
func InOrder() ReplayOption { return orderOption(journal.BranchesForward) }
