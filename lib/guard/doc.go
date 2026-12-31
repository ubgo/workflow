// Package guard refuses a start that does not say where it comes from.
//
// Each start can carry a source, such as "web" or "import" (the field Source of
// workflow.StartRequest). With it a list of runs shows who started what. Use this
// package when that must never be missing. Give the guard to the engine:
//
//	eng := engine.New(backend, engine.InterceptStart(guard.RequireSource("web", "import")))
//
// [RequireSource] checks the starts that come from outside, and lets those pass
// that the library makes: a child run, a tick of a schedule, and a start inside a
// call for which the library makes the key. A start inside a call that has its own
// key is checked.
//
// A start that is refused gets [ErrSource], which also matches
// workflow.ErrMisuse, and no run is made. The error says which flow it was, and
// which source it had.
package guard
