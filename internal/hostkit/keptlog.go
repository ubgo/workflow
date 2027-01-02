package hostkit

import (
	"context"
	"log/slog"
)

// KeptLog is l with a handler that cannot end or fail what writes to it: when the handler of
// the app panics or ends its goroutine, the line is lost and nothing else happens. A claim that
// names a run it cannot read in the log would fail else, and with it the claim of all others.
func KeptLog(l *slog.Logger) *slog.Logger { return slog.New(keptHandler{l.Handler()}) }

// keptHandler calls a handler of the app apart.
type keptHandler struct{ of slog.Handler }

// Enabled is that of the handler. When it does not come to an answer there is no line.
func (k keptHandler) Enabled(ctx context.Context, level slog.Level) (isOn bool) {
	apart(func() { isOn = k.of.Enabled(ctx, level) })
	return isOn
}

func (k keptHandler) Handle(ctx context.Context, r slog.Record) (err error) {
	apart(func() { err = k.of.Handle(ctx, r) })
	return err
}

// WithAttrs implements slog.Handler.
func (k keptHandler) WithAttrs(as []slog.Attr) slog.Handler {
	apart(func() { k.of = k.of.WithAttrs(as) })
	return k
}

// WithGroup implements slog.Handler.
func (k keptHandler) WithGroup(name string) slog.Handler {
	apart(func() { k.of = k.of.WithGroup(name) })
	return k
}

// apart calls fn on a goroutine of its own, waits for it, and drops its panic.
func apart(fn func()) {
	over := make(chan struct{})
	go func() {
		defer close(over)
		defer func() { _ = recover() }()
		fn()
	}()
	<-over
}
