// Package backendtest is the test that every storage of the engine has to pass.
// You need it when you write a backend.Backend of your own, or a wrapper around
// one. An app that uses package memory or package sqlstore does not: their own
// tests run it.
//
// Call [Suite] in a test, and say in a [Harness] how to make an empty backend:
//
//	func TestConformance(t *testing.T) {
//		backendtest.Suite(t, backendtest.Harness{New: newBackend})
//	}
//
// It checks what the engine relies on: one run for one key, a run that never
// goes to two workers, a late write that is refused, a signal that is never
// lost, limits and schedules when several workers ask at once, and whole flows
// run by an engine on the backend. The cases of an optional ability, such as
// limits or queries, run only when the backend says that it has it
// (backend.Abilities). A backend that leaves cases out with Harness.Skip does
// not keep those promises. Of two abilities the suite sees only that their methods are
// there, so test them yourself: backend.CapTx, where a run has to come, end and be read
// with the transaction of the app and go with its rollback, and backend.CapNotify, where a
// waiting worker has to hear of work.
//
// Two more tests are for a backend that passes the suite. [Invariants] runs
// several workers while runs start, stop and stall at random. [SignalRace] sends
// a signal at the worst moment, for a backend that has a second way to deliver
// one.
//
// Passing is needed and is not enough. All of it runs in one process. Also start
// two processes on your backend, kill one in the middle of a call, and count
// what was done.
package backendtest
