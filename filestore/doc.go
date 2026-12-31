// Package filestore keeps runs in a folder, for a laptop, a script or a CI
// job: workflow.RunInline with a Store from here survives the process, and a
// later RunInline with the same id continues the run.
//
//	store := filestore.Dir(".runs")
//	out, err := workflow.RunInline(ctx, Deploy, in, workflow.Store(store), workflow.RunIDOf("deploy-42"))
//
// Each run is a folder with one JSON file per version of a record and one
// index, run.json, that names the versions in use. A write adds the new
// record files first and then replaces the index in one rename, so a crash
// leaves the run as it was before the write or after it, never between. A
// write that changes several runs (a parent and its children) first puts all
// their new indexes in one file, .commit, which the next one to come finishes.
//
// One process runs a run at a time: a lock file per run is held from the
// moment the run is taken until it is given back, and the system drops it when
// the process dies. Any process may deliver a signal meanwhile. Nothing here
// fires a timer: a run that sleeps goes on when somebody runs it again.
//
// The store needs the file locks of a Unix system (Linux, macOS, the BSDs). On
// Windows it takes no run and saves none: both return an error.
package filestore
