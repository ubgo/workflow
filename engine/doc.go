// Package engine runs flows: its workers claim due runs from a backend, run
// one pass of the flow over the backend's journal, and settle. Every rule of a
// run's life is written here once: leases with renewal and the self-fence,
// wake-ups, timeouts, children, schedules, the admission under limits, and the
// operations that change a run or wake a worker. A backend only stores and
// claims; what every backend must decide alike inside its own write, such as
// the version a new run gets, is a function of engine/backend.
//
// What needs a backend and no engine is a package of its own:
//
//   - engine/backend: the contract a backend implements, its rows and its
//     optional abilities. An app names it for what it hands the engine or gets
//     back, such as backend.RunQuery and backend.MaxRuns.
//   - engine/history: the saved history of a run, and files for the replay
//     check before a deploy.
//   - engine/limits: who holds a full limit.
//   - engine/versions: which version of a flow new runs get.
//   - engine/backendtest: the suite every backend passes.
//
// The examples of a method are listed by "go doc -ex
// github.com/ubgo/workflow/engine.Engine", and one is printed by "go doc
// github.com/ubgo/workflow/engine.ExampleEngine_Reset_failedChild".
//
// The engine is standard library only and imports nothing above the
// contract.
package engine
