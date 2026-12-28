package engine

import (
	"log/slog"

	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// hooksOf gives a pass the engine's hooks, wrapped by the core's own wrapper
// (hostkit.WatchHooks, the one RunInline uses): hooks are watch-only (design
// 4.2), so a hook's panic is recovered there, logged at Error once and
// changes nothing. A Before that panicked leaves the ctx as it got it.
func (e *Engine) hooksOf() []journal.Hooks {
	if len(e.opt.hooks) == 0 {
		return nil
	}
	return hostkit.WatchHooks(e.opt.hooks, func(what string, c journal.CallInfo, v any) {
		e.logf(slog.LevelError, "a hook panicked", "hook", what, "run", c.Run, "pass", c.Pass, "call", c.Key, "panic", v)
	})
}
