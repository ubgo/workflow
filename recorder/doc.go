// Package recorder keeps a history of runs in storage of your own.
//
// The engine keeps a finished run for as long as its retention says, a month
// perhaps. The recorder copies each run to a Store, where it stays for as long
// as you want: one row for the run, and one for each saved call, event and
// kept signal. Take it when somebody asks what happened to an order last
// winter. You do not need it to look at runs the engine still has, and a run
// cannot be resumed or reset from it.
//
//	rec, err := recorder.New(store) // recorder/sqlrecorder has one for SQL
//	eng := engine.New(backend, engine.Observe(rec.Observer()))
//	src, err := recorder.FromEngine(eng)
//	fill, err := rec.Reconciler(src, recorder.WithRetention(keep))
//	go rec.Run(ctx)  // writes what the observer heard
//	go fill.Run(ctx) // copies what it missed, and prunes
//
// # Two halves
//
// Both write to one store, and you want both:
//
//   - Recorder.Observer is a workflow.Observer. The engine hands it every
//     saved record and every change of a run's status, at most once. It
//     never blocks: a notice goes into a bounded buffer that Recorder.Run
//     writes to the Store, and a notice that finds the buffer full is
//     dropped and counted.
//   - Reconciler fills what the observer missed. A crash between a save and
//     its notice loses that notice, a full buffer drops one, and an engine
//     the observer is not on, such as another process that starts, runs or
//     cancels runs, tells it nothing. The reconciler reads the engine's runs
//     (Query) and copies each run that stopped from the engine's whole view
//     of it (the journal), so a finished run's copy is complete. A run still
//     going gets its status, instance, generation, attempt and version from
//     the engine's row.
//
// The engine must keep a run for longer than the reconciler needs to come by
// (every 30 seconds, see WithEvery): what the engine pruned first is lost. A
// store that fails never fails a run. WithOnError is told, and the reconciler
// tries again.
//
// Every write is an upsert merged by MergeRun and MergeCall, so the two
// halves, several processes and repeated writes land on one copy. A copy is
// the engine's state when it was read, so a newer copy always lands; notices
// fill in between copies. A notice writes the generation and attempt as
// unknown (0), though it carries them: only a copy sets them. Replicas'
// clocks differ, so a notice can show a state the engine has left, and a slow
// pass's copy can hide a newer notice, until the next pass: the history
// converges to the engine rather than freezing on a wrong state.
//
// # What it keeps of your data
//
// Payloads are closed by default: no input or output is kept unless the app
// asks (WithOutputs, WithInputs), every kept body passes the Redactor first,
// and a body over the bound is dropped with its size kept. The end of a child
// or a group, which the engine keeps as a signal of its own, wraps other runs'
// outputs and errors where a Redactor would not find them: its body is never
// kept, only its size. Error messages are kept (redacted), and so is what
// names a run: its key, labels and source. Retention prunes in two stages (the
// calls first, the run row later) and can hand rows to an archive before they
// are deleted.
//
// # Stores
//
// MemoryStore keeps the history in the process, for tests and tools;
// recorder/sqlrecorder keeps it in SQLite, Postgres or MySQL. For another
// place implement Store, with MergeRun and MergeCall for its writes, and prove
// it with recordertest.StoreSuite.
package recorder
