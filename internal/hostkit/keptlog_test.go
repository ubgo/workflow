package hostkit_test

import (
	"bytes"
	"context"
	"log/slog"
	"runtime"
	"strings"
	"testing"

	"github.com/ubgo/workflow/internal/hostkit"
)

// brokenLog is a log handler whose methods do fails instead of their work.
type brokenLog struct{ fails func() }

func (b brokenLog) Enabled(context.Context, slog.Level) bool  { b.fails(); return true }
func (b brokenLog) Handle(context.Context, slog.Record) error { b.fails(); return nil }
func (b brokenLog) WithAttrs([]slog.Attr) slog.Handler        { b.fails(); return b }
func (b brokenLog) WithGroup(string) slog.Handler             { b.fails(); return b }

// isOn is a brokenLog that fails only once a line is written.
type isOn struct{ brokenLog }

func (isOn) Enabled(context.Context, slog.Level) bool { return true }

// A log handler that panics, or ends its goroutine, loses its line, and who wrote it goes on.
func TestABrokenLogHandlerLosesItsLineAlone(t *testing.T) {
	for what, fails := range map[string]func(){"panics": func() { panic("no disk") }, "ends its goroutine": runtime.Goexit} {
		for _, h := range []slog.Handler{brokenLog{fails}, isOn{brokenLog{fails}}} {
			wentOn := make(chan bool, 2)
			go func() {
				defer func() { wentOn <- false }() // the first answer counts
				l := hostkit.KeptLog(slog.New(h))
				l.Warn("a line")
				l.With("run", "r_1").WithGroup("g").Error("another")
				wentOn <- true
			}()
			if !<-wentOn {
				t.Errorf("a handler %T that %s ended who wrote to it", h, what)
			}
		}
	}
}

// A handler that works gets each line, its level, attributes and groups.
func TestAKeptLogWritesEachLine(t *testing.T) {
	var b bytes.Buffer
	l := hostkit.KeptLog(slog.New(slog.NewTextHandler(&b, &slog.HandlerOptions{Level: slog.LevelWarn})))
	l.Info("too low")
	l.With("run", "r_1").WithGroup("g").Warn("a line", "n", 2)
	if s := b.String(); strings.Contains(s, "too low") || !strings.Contains(s, `msg="a line" run=r_1 g.n=2`) {
		t.Errorf("the log has %q", s)
	}
}
