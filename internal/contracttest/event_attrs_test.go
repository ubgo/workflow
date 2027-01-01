package contracttest

import (
	"encoding/json"
	"log/slog"
	"math"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// What an Event keeps of its attributes is what the docs of Attrs say, and no value of a
// float stops the run.
func TestWhatAnEventKeepsOfItsAttributes(t *testing.T) {
	save := func(attrs ...slog.Attr) (string, error) {
		saved := ""
		fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
			return 1, workflow.Event(ctx, "line", "m", workflow.Attrs(attrs...))
		})
		_, err := workflow.RunInline(bg, fl, 0, workflow.Observe(func(o workflow.Observed) {
			if o.Record.Kind == journal.KindEvent {
				saved = string(o.Record.Output)
			}
		}))
		if err != nil {
			return "", err
		}
		var line journal.EventLine
		if err := json.Unmarshal([]byte(saved), &line); err != nil {
			t.Fatalf("setting: %q is no line: %v", saved, err)
		}
		b, err := json.Marshal(line.Attrs) // by key
		return string(b), err
	}
	for name, x := range map[string]struct {
		attrs []slog.Attr
		want  string
	}{
		"groups without a key":  {[]slog.Attr{slog.Group("", slog.Int("x", 1)), slog.Group("", slog.Int("y", 2), slog.Group("", slog.Int("z", 3)))}, `{"x":1,"y":2,"z":3}`},
		"floats JSON has not":   {[]slog.Attr{slog.Float64("a", math.NaN()), slog.Float64("b", math.Inf(1)), slog.Float64("c", math.Inf(-1)), slog.Float64("d", 0.5)}, `{"a":"NaN","b":"+Inf","c":"-Inf","d":0.5}`},
		"one key twice":         {[]slog.Attr{slog.Int("x", 1), slog.Group("g", slog.Int("y", 2), slog.Int("y", 3)), slog.Group("", slog.Int("x", 4))}, `{"g":{"y":3},"x":4}`},
		"one key in two groups": {[]slog.Attr{slog.Int("x", 1), slog.Group("g", slog.Int("x", 2)), slog.Group("h", slog.Int("x", 3))}, `{"g":{"x":2},"h":{"x":3},"x":1}`},
	} {
		if got, err := save(x.attrs...); err != nil || got != x.want {
			t.Errorf("%s: saved %s, %v; want %s", name, got, err, x.want)
		}
	}
}
