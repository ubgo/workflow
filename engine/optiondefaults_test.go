package engine

import (
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"
)

// zeroOptions gives each option that takes a number its zero and a negative
// value. An app passes its own settings through, and one that is not set is 0.
var zeroOptions = map[string]func(sign int) Option{
	"Grace":         func(n int) Option { return Grace(time.Duration(n)) },
	"GiveBackDelay": func(n int) Option { return GiveBackDelay(time.Duration(n)) },
	"MaxReclaims":   func(n int) Option { return MaxReclaims(n) },
	"History":       func(n int) Option { return History(n, int64(n)) },
	"Poll":          func(n int) Option { return Poll(time.Duration(n)) },
	"Lease":         func(n int) Option { return Lease(time.Duration(n)) },
	"KeptKeys":      func(n int) Option { return KeptKeys(time.Duration(n)) },
	"Retention":     func(n int) Option { return Retention(time.Duration(n)) },
}

var zeroWorkerOptions = map[string]func(sign int) WorkerOption{
	"Slots":         func(n int) WorkerOption { return Slots(n) },
	"LiveWithin":    func(n int) WorkerOption { return LiveWithin(time.Duration(n)) },
	"UnservedAfter": func(n int) WorkerOption { return UnservedAfter(time.Duration(n)) },
}

// An option given 0, or less, is the option not given: the same settings
// reach the engine. Lease(0) once ran nothing and said nothing.
func TestZeroIsTheDefaultOfEveryOption(t *testing.T) {
	plain := New(nil, Node("n"))
	for name, opt := range zeroOptions {
		for _, n := range []int{0, -1} {
			got := New(nil, Node("n"), opt(n)).opt
			got.log, got.codec = plain.opt.log, plain.opt.codec
			if !reflect.DeepEqual(got, plain.opt) {
				t.Errorf("%s(%d) changes the settings:\n got %+v\nwant %+v", name, n, got, plain.opt)
			}
		}
	}
	want := plain.Worker().opt
	for name, opt := range zeroWorkerOptions {
		for _, n := range []int{0, -1} {
			if got := plain.Worker(opt(n)).opt; !reflect.DeepEqual(got, want) {
				t.Errorf("%s(%d) changes the worker's settings:\n got %+v\nwant %+v", name, n, got, want)
			}
		}
	}
}

// numberOption is the head of an exported option that takes a number.
var numberOption = regexp.MustCompile(`(?m)^func ([A-Z]\w*)\(\w+ (?:time\.Duration|int|int64)\b[^)]*\) (Option|WorkerOption) `)

// A new option with a number belongs in the lists above.
func TestEveryNumberOptionIsChecked(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range numberOption.FindAllStringSubmatch(string(src), -1) {
			found++
			if zeroOptions[m[1]] == nil && zeroWorkerOptions[m[1]] == nil {
				t.Errorf("%s: %s takes a number and is not checked with 0", f, m[1])
			}
		}
	}
	if want := len(zeroOptions) + len(zeroWorkerOptions); found != want {
		t.Errorf("found %d options that take a number, the lists have %d", found, want)
	}
}

// Logger takes the app's logger, and nil is silence.
func TestLoggerIsTheAppsOwn(t *testing.T) {
	var out strings.Builder
	New(nil, Logger(slog.New(slog.NewTextHandler(&out, nil)).With("app", "shop"))).logf(slog.LevelWarn, "claim failed", "node", "n")
	if got := out.String(); !strings.Contains(got, `level=WARN msg="claim failed" app=shop node=n`) {
		t.Errorf("logged %q", got)
	}
	New(nil, Logger(nil)).logf(slog.LevelError, "nobody reads this")
}
