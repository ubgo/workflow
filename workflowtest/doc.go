// Package workflowtest holds what a team tests its flows with.
//
// Check runs a flow to its end and then over its own history
// again, in several branch orders; Replay and ReplayDir are the gate that
// finds, before a deploy, a change that would stop running flows; Answers
// answers waits; Requires fails a test when a host lacks what a flow needs.
//
// The suites a store has to pass are in package journal/journaltest.
package workflowtest
