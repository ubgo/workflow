// Module recorder keeps a run history the app owns: a workflow.Observer sink
// with a reconciler that reads the engine's journal (design decision D11).
module github.com/ubgo/workflow/recorder

go 1.24.0

require github.com/ubgo/workflow v0.0.0

// For work in this repository. A release changes the version above and keeps this
// line; Go ignores it in an app that imports the module.
replace github.com/ubgo/workflow => ../

retract v0.2.4
