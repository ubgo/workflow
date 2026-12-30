// Module sentry sends workflow failures to Sentry. It is apart from the
// library because it needs sentry-go, which an app that does not report to
// Sentry never downloads.
module github.com/ubgo/workflow/sentry

go 1.24.0

require (
	github.com/getsentry/sentry-go v0.45.1
	github.com/ubgo/workflow v0.0.0
)

require (
	github.com/google/go-cmp v0.6.0 // indirect
	golang.org/x/sys v0.38.0 // indirect
	golang.org/x/text v0.14.0 // indirect
)

// The release drops the replace and requires the tagged core.
replace github.com/ubgo/workflow => ../

retract v0.2.4
