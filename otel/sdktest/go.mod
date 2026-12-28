// Module sdktest proves the otel module against the OpenTelemetry SDK. It is
// test-only and never released, so the SDK never reaches an app that imports
// the otel module.
module github.com/ubgo/workflow/otel/sdktest

go 1.24.0

require (
	github.com/ubgo/workflow v0.0.0
	github.com/ubgo/workflow/otel v0.0.0
	go.opentelemetry.io/otel v1.38.0
	go.opentelemetry.io/otel/sdk v1.38.0
	go.opentelemetry.io/otel/sdk/metric v1.38.0
)

require (
	github.com/go-logr/logr v1.4.3 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	github.com/google/uuid v1.6.0 // indirect
	go.opentelemetry.io/auto/sdk v1.1.0 // indirect
	go.opentelemetry.io/otel/metric v1.38.0 // indirect
	go.opentelemetry.io/otel/trace v1.38.0 // indirect
	golang.org/x/sys v0.38.0 // indirect
)

replace (
	github.com/ubgo/workflow => ../../
	github.com/ubgo/workflow/otel => ../
)
