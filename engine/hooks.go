package engine

import (
	"context"
	"log/slog"
	"slices"

	"github.com/ubgo/workflow/journal"
)

// hooksOf gives a pass the engine's hooks, each wrapped so that its panic is
// logged: hooks are watch-only (design 4.2), so the core recovers a panic and
// changes nothing, and the host is the one that reports it. A Before that
// panicked leaves the ctx as it got it.
func (e *Engine) hooksOf() []journal.Hooks {
	if len(e.opt.hooks) == 0 {
		return nil
	}
	hs := slices.Clone(e.opt.hooks)
	report := func(what string, c journal.CallInfo) {
		if v := recover(); v != nil {
			e.logf(slog.LevelError, "a hook panicked", "hook", what, "run", c.Run, "call", c.Key, "panic", v)
			panic(v) // the core recovers it; the try goes on unchanged
		}
	}
	for i, h := range hs {
		if b := h.Before; b != nil {
			hs[i].Before = func(ctx context.Context, c journal.CallInfo) context.Context {
				defer report("Before", c)
				return b(ctx, c)
			}
		}
		if a := h.After; a != nil {
			hs[i].After = func(ctx context.Context, c journal.CallInfo, r journal.CallResult) {
				defer report("After", c)
				a(ctx, c, r)
			}
		}
	}
	return hs
}
