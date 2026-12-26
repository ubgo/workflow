// Package workflowtest holds what a team and a store author test with.
//
// For flows: Check runs a flow to its end and then over its own history
// again, in several branch orders; Replay and ReplayDir are the gate that
// finds, before a deploy, a change that would stop running flows; Answers
// answers waits; Requires fails a test when a host lacks what a flow needs.
//
// For stores: JournalSuite and FlowSuite are the conformance suites every
// journal passes.
package workflowtest
