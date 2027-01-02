package seal

import "context"

// originKey holds the Origin of the start an interceptor is handed. Only
// this module can set it; an interceptor reads it through
// workflow.StartOrigin.
type originKey struct{}

// WithOrigin is ctx carrying o as the Origin of the start being intercepted.
// The engine sets it on the ctx of every interceptor layer, from the origin
// it took at entry, so a ctx an interceptor saved or wrapped never changes
// what a later layer reads.
func WithOrigin(ctx context.Context, o Origin) context.Context {
	return context.WithValue(ctx, originKey{}, o)
}

// OriginOf is the Origin ctx carries for an intercepted start, or the zero
// Origin, an outside caller's. It is for reading only: a host decides from
// the origin it took at entry, never from ctx.
func OriginOf(ctx context.Context) Origin {
	o, _ := ctx.Value(originKey{}).(Origin)
	return o
}
