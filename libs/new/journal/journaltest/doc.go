// Package journaltest holds the suites a journal store has to pass. They are
// for who writes a store; who tests a flow uses package workflowtest.
//
//	h := journaltest.Harness{New: open, Reopen: reopen}
//	t.Run("journal", func(t *testing.T) { journaltest.JournalSuite(t, h) })
//	t.Run("flows", func(t *testing.T) { journaltest.FlowSuite(t, h) })
//
// JournalSuite proves the store alone: leases, records, signals, resets.
// FlowSuite proves on it what a flow is promised, with RunInline or, with
// Harness.Hosted, on a host with workers. InteractSuite runs random stories in
// which the rules meet each other. KillSuite kills a real process at every
// write, for a store that outlives one.
package journaltest
