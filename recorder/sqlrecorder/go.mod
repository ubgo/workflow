// Module sqlrecorder keeps the recorder's history in a SQL database. It
// imports no SQL driver: the app brings its own.
module github.com/ubgo/workflow/recorder/sqlrecorder

go 1.24.0

require (
	github.com/ubgo/workflow v0.0.0
	github.com/ubgo/workflow/recorder v0.0.0
)

// For work in this repository. A release changes the versions above and keeps
// these lines; Go ignores them in an app that imports the module.
replace (
	github.com/ubgo/workflow => ../../
	github.com/ubgo/workflow/recorder => ../
)

retract v0.2.4
