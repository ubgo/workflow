package sentry_test

import (
	"bytes"
	"log"
	"log/slog"
	"strings"
	"testing"

	sentrygo "github.com/getsentry/sentry-go"

	"github.com/ubgo/workflow/sentry"
)

// defaultLog is what goes to slog.Default until the test ends.
func defaultLog(t *testing.T) *bytes.Buffer {
	var b bytes.Buffer
	was, out, flags := slog.Default(), log.Writer(), log.Flags()
	slog.SetDefault(slog.New(slog.NewTextHandler(&b, nil)))
	t.Cleanup(func() { slog.SetDefault(was); log.SetOutput(out); log.SetFlags(flags) }) // SetDefault turns package log to itself too
	return &b
}

// TestLogsUnlessTold: a failure that could not be sent is in the app's own log, also
// when nobody thought of WithLogger.
func TestLogsUnlessTold(t *testing.T) {
	logs := defaultLog(t)
	breaks := sentry.WithEvent(func(*sentrygo.Event, sentry.Failure) *sentrygo.Event { panic("oops") })
	for what, c := range map[string]struct {
		opts []sentry.Option
		want bool
	}{"by default": {[]sentry.Option{breaks}, true}, "with a nil logger": {[]sentry.Option{breaks, sentry.WithLogger(nil)}, false}} {
		logs.Reset()
		rep, tr := started(t, c.opts...)
		rep.Observer()(failedRun("bad"))
		flushed(t, rep, tr)
		if got := strings.Contains(logs.String(), "panicked"); got != c.want {
			t.Errorf("%s: logged %v, want %v: %s", what, got, c.want, logs)
		}
	}
}
