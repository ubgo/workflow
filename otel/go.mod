module github.com/ubgo/workflow/otel

go 1.24.0

require (
	github.com/ubgo/workflow v0.0.0
	go.opentelemetry.io/otel v1.38.0
	go.opentelemetry.io/otel/metric v1.38.0
	go.opentelemetry.io/otel/trace v1.38.0
)

// For work in this repository. A release changes the version above and keeps this
// line; Go ignores it in an app that imports the module.
replace github.com/ubgo/workflow => ../

retract v0.2.4
