// Package recorder keeps a run history the app owns (design decision D11).
//
// While a run is kept, its journal is its history. The recorder copies that
// history to long-term storage, so it outlives the engine's retention: one
// run row per run, and one row per saved call, event and kept signal.
//
// It has two halves:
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
// Every write is an upsert merged by MergeRun and MergeCall, so the two
// halves, several processes and repeated writes land on one copy. A copy is
// the engine's state when it was read, so a newer copy always lands; notices
// fill in between copies. A notice writes the generation and attempt as
// unknown (0), though it carries them: only a copy sets them. Replicas'
// clocks differ, so a notice can show a state the engine has left, and a slow
// pass's copy can hide a newer notice, until the next pass: the history
// converges to the engine rather than freezing on a wrong state.
//
// Payloads are closed by default: no input or output is kept unless the app
// asks (Outputs, Inputs), every kept body passes the Redactor first, and a
// body over the bound is dropped with its size kept. The end of a child or a
// group, which the engine keeps as a signal of its own, wraps other runs'
// outputs and errors where a Redactor would not find them: its body is never
// kept, only its size. Error messages are kept (redacted), and so is what
// names a run: its key, labels and source. Retention prunes in two
// stages (the calls first, the run row later) and can hand rows to an
// archive before they are deleted.
//
// Bring your own store by implementing Store; recordertest.StoreSuite proves
// it. MemoryStore is the in-process one, for tests, tools and apps that keep
// their history elsewhere through Retention.Archive.
package recorder
