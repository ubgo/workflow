// Module recorder keeps a run history the app owns: a workflow.Observer sink
// with a reconciler that reads the engine's journal (design decision D11).
module github.com/ubgo/workflow/recorder

go 1.24.0

require github.com/ubgo/workflow v0.0.0

// The release drops this replace and requires the tagged core.
replace github.com/ubgo/workflow => ../
