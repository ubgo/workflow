package recorder_test

import (
	"bytes"
	"context"
	"log"
	"log/slog"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
)

// defaultLog is what goes to slog.Default until the test ends.
func defaultLog(t *testing.T) *bytes.Buffer {
	var b bytes.Buffer
	was, out, flags := slog.Default(), log.Writer(), log.Flags()
	slog.SetDefault(slog.New(slog.NewTextHandler(&b, nil)))
	t.Cleanup(func() { slog.SetDefault(was); log.SetOutput(out); log.SetFlags(flags) }) // SetDefault turns package log to itself too
	return &b
}

// TestLogsUnlessTold: a gap in the history is in the app's own log, also when nobody
// thought of WithOnError.
func TestLogsUnlessTold(t *testing.T) {
	logs := defaultLog(t)
	for what, c := range map[string]struct {
		opts []recorder.Option
		want bool
	}{"by default": {nil, true}, "with a nil function": {[]recorder.Option{recorder.WithOnError(nil)}, false}} {
		logs.Reset()
		rec, err := recorder.New(recorder.NewMemoryStore(), append(c.opts, recorder.WithBuffer(1))...)
		if err != nil {
			t.Fatal(err)
		}
		for range 2 { // the second finds the buffer full
			rec.Observer()(workflow.Observed{Run: "r", Flow: "f", Status: workflow.StatusDone})
		}
		ctx, stop := context.WithCancel(t.Context())
		stop()
		if err := rec.Run(ctx); err != nil {
			t.Fatal(err)
		}
		if got := strings.Contains(logs.String(), "op=drop"); got != c.want || rec.Stats().Dropped != 1 {
			t.Errorf("%s: logged %v, want %v, stats %+v: %s", what, got, c.want, rec.Stats(), logs)
		}
	}
}
