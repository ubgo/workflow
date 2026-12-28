package seal

import (
	"bytes"
	"context"
	"sync/atomic"
)

// startMark is the one start a library caller means: who built it, for which
// flow, key and input. It is taken once.
type startMark struct {
	origin Origin
	flow   string
	key    string
	input  []byte
	taken  atomic.Bool
}

type startKey struct{}

// WithStart marks the next start made with ctx as built by o, for exactly
// this flow, key and input. A host reads it with TakeStart; the Origin a
// StartRequest carries is a copy for reading and is never trusted, since any
// caller can copy one.
func WithStart(ctx context.Context, o Origin, flow, key string, input []byte) context.Context {
	return context.WithValue(ctx, startKey{}, &startMark{origin: o, flow: flow, key: key, input: bytes.Clone(input)})
}

// TakeStart is the Origin of a start: the mark's, once, when ctx carries a
// mark for this flow, key and input; else the zero Origin, a start from any
// outside caller.
func TakeStart(ctx context.Context, flow, key string, input []byte) Origin {
	m, _ := ctx.Value(startKey{}).(*startMark)
	if m == nil || m.flow != flow || m.key != key || !bytes.Equal(m.input, input) || !m.taken.CompareAndSwap(false, true) {
		return Origin{}
	}
	return m.origin
}
