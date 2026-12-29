// Module sqlrecorder keeps the recorder's history in a SQL database. It
// imports no SQL driver: the app brings its own.
module github.com/ubgo/workflow/recorder/sqlrecorder

go 1.24.0

require (
	github.com/ubgo/workflow v0.0.0
	github.com/ubgo/workflow/recorder v0.0.0
)

// The release drops these replaces and requires the tagged modules.
replace (
	github.com/ubgo/workflow => ../../
	github.com/ubgo/workflow/recorder => ../
)
