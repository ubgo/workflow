module github.com/ubgo/workflow/otel

go 1.24.0

require (
	github.com/ubgo/workflow v0.0.0
	go.opentelemetry.io/otel v1.38.0
	go.opentelemetry.io/otel/metric v1.38.0
	go.opentelemetry.io/otel/trace v1.38.0
)

// The release drops the replace: it builds against the tagged core.
replace github.com/ubgo/workflow => ../
