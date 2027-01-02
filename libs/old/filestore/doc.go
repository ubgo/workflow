// Package filestore keeps runs in a folder on disk, with no server and no
// database. It is for a program that runs on one machine and must not start
// from zero after a crash: a command line tool, a script, a CI job.
//
//	store := filestore.Dir(".runs")
//	out, err := workflow.RunInline(ctx, deploy, in, workflow.Store(store), workflow.RunIDOf("deploy-42"))
//
// Run the program again with the same id and the same input, and the run goes
// on: every call that finished returns its saved result, and is not made again.
// A run that is done returns its saved output.
//
// Nothing here works in the background. A run that sleeps or waits for a signal
// goes on when somebody runs it again. For many runs, for several machines, or
// for schedules, use the engine over a database (packages engine and sqlstore).
//
// # What goes wrong
//
// One process at a time works on a run. A second one that asks for it gets
// journal.ErrLeaseLost. The lock ends with the process, also when it is killed.
// The same id with another input is refused with workflow.ErrKeyConflict: a
// changed input is a new run, with a new id.
//
// A file that a person or a full disk damaged stops its own run only.
// [Store.Runs] lists the others, and returns a [DamagedError] with the names of
// the folders it could not read. A run whose folder was deleted is a run that never
// was, also when a crash had cut a write to it short.
//
// A write that changes several runs, such as the cancel of a parent and its child,
// goes through the file .commit. After a crash the next call finishes it. While it
// cannot, on a full disk or because .commit itself is damaged, every call returns an
// error that names the file and the folder, since a later write would be undone. Make
// room and call again. Deleting .commit gives the store free and loses that write, or
// leaves it done for some of its runs only.
//
// A call waits while another process writes in the folder. That takes an instant,
// unless the process is stopped in the middle, and then the ctx of the call ends
// the wait.
//
// The store needs the file locks of a Unix system, such as Linux or macOS. On
// Windows, Solaris and AIX it takes no run and saves none: both return an error.
//
// Two run ids that differ only in capitals, such as Order-1 and order-1, share a folder
// on a disk that ignores case, usual on macOS: nothing is mixed, but the second run is
// refused, since the folder holds the other run or is in use by another process. Use ids
// that differ in something else.
//
// # What is in the folder
//
// Each run has a folder with a file run.json and one JSON file for each saved
// call or signal. The new files are written first, and then one rename puts the
// new run.json in place, so a crash leaves the run as it was before the write
// or after it, never between. Every payload, an input or a result, is plain
// JSON written in base64, which hides nothing, unless the store has another codec
// (journal.WithCodec and package codec). So only the user who runs the program can
// read what it writes: a new folder has the mode 0700 and a new file 0600. A folder
// that is there already keeps its own. Nothing deletes old runs.
package filestore
