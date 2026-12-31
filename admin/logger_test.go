package admin_test

import (
	"bytes"
	"log"
	"log/slog"
	"strings"
	"testing"

	"github.com/ubgo/workflow/admin"
)

// defaultLog is what goes to slog.Default until the test ends.
func defaultLog(t *testing.T) *bytes.Buffer {
	var b bytes.Buffer
	was, out, flags := slog.Default(), log.Writer(), log.Flags()
	slog.SetDefault(slog.New(slog.NewTextHandler(&b, nil)))
	t.Cleanup(func() { slog.SetDefault(was); log.SetOutput(out); log.SetFlags(flags) }) // SetDefault turns package log to itself too
	return &b
}

// TestLogsUnlessTold: the client sees a bare 500, so the app's own log must have the
// error, also when nobody thought of WithLogger.
func TestLogsUnlessTold(t *testing.T) {
	logs := defaultLog(t)
	wd := newWorld(t)
	wd.serve(orderV1)
	for what, c := range map[string]struct {
		opts []admin.HandlerOption
		want bool
	}{"by default": {nil, true}, "with a nil logger": {[]admin.HandlerOption{admin.WithLogger(nil)}, false}} {
		logs.Reset()
		do(t, newHandler(t, admin.New(engineOver(wd, leaky{wd.be})), (&allowAll{}).auth(), c.opts...), "GET", "/runs/r_any", "")
		if got := strings.Contains(logs.String(), "hunter2"); got != c.want {
			t.Errorf("%s: logged %v, want %v: %s", what, got, c.want, logs)
		}
	}
}

// TestANilOptionIsPassedOver: an app may give the nil it has for an option it does not use.
func TestANilOptionIsPassedOver(t *testing.T) {
	wd := newWorld(t)
	a := admin.New(wd.eng, nil, admin.WithNodesWithin(0))
	if _, err := admin.NewHandler(a, admin.Auth[string]{}, nil, admin.WithLogger(nil)); err != nil {
		t.Fatal(err)
	}
}
