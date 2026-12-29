package otel

import (
	"time"

	"go.opentelemetry.io/otel/trace"
)

// guarded runs fn, which may reach code the app supplied: a span name
// function, a clock, a provider's span processors, samplers and readers. Its
// panic stops there and is dropped, told to nobody: the OpenTelemetry API's own
// error handler (otel.Handle) sits in its root package, which would bring
// three more modules to every app. Without this the engine would give the run back on every
// running notice, forever, for a bug in a span name. Every entry of the
// Observer, the Hooks and Shutdown goes through it.
func guarded(fn func()) {
	defer func() { _ = recover() }()
	fn()
}

// or is what fn returns, or fallback when it panics.
func or[T any](fallback T, fn func() T) T {
	v := fallback
	guarded(func() { v = fn() })
	return v
}

// now is the time by the app's clock, the real time when that panics.
func (i *Instrumentation) now() time.Time { return or(time.Now(), i.cfg.clock.Now) }

// made reports whether a tracer made span under parent. A tracer that makes
// no spans (a no-op provider, a global one with no SDK set) hands back the
// parent's span context in a span that records nothing: keeping that span
// would hide the app's own live one. A span the SDK did not sample has its own
// id, so it is kept.
func made(span trace.Span, parent trace.SpanContext) bool {
	sc := span.SpanContext()
	return sc.IsValid() && sc.SpanID() != parent.SpanID()
}
