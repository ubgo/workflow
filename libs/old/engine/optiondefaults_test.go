package engine

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// Looking counts the workers of e that look for work, or that will without a new
// wake, a new slot or a timer: the ones whose loop is not parked, or is parked
// and was woken since its look began. For a test that says no look comes.
func Looking(e *Engine) (n int) {
	e.mu.Lock()
	ws := slices.Clone(e.workers)
	e.mu.Unlock()
	for _, w := range ws {
		w.mu.Lock()
		if !w.state.parked || w.state.sawWake != e.wake.count() || w.state.sawFreed != w.freed.count() {
			n++
		}
		w.mu.Unlock()
	}
	return n
}

// Resting waits until every worker of e waits for a wake, a slot or its poll, with no pass
// and no round of schedules under way. It is Idle without its wake. A poll that has come
// and that the loop has not taken yet looks like one that has not.
func Resting(ctx context.Context, e *Engine) error {
	e.mu.Lock()
	ws := slices.Clone(e.workers)
	e.mu.Unlock()
	for _, w := range ws {
		for rests := false; !rests; {
			w.mu.Lock()
			next, freed, s := w.looped.changed(), w.freed.changed(), w.state
			rests = s.parked && !s.firing && s.running == 0 && s.sawWake == e.wake.count() && s.sawFreed == w.freed.count()
			w.mu.Unlock()
			if rests {
				continue
			}
			select {
			case <-next:
			case <-freed:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	return nil
}

// Rest puts f in the place of the pause of Idle between two looks that fail. Call it
// before the engine is used.
func Rest(e *Engine, f func(time.Duration) <-chan time.Time) { e.rest = f }

// closed is a poll that has come.
func closed() <-chan time.Time {
	c := make(chan time.Time)
	close(c)
	return c
}

// A caller that waits for a run hears of every change in the process. The longer
// it waited, the longer it puts off its next look, up to 50 ms.
func TestAWaitPutsOffItsLooksUpToACap(t *testing.T) {
	for waited, want := range map[time.Duration]time.Duration{
		0: 0, 80 * time.Millisecond: 10 * time.Millisecond, 400 * time.Millisecond: 50 * time.Millisecond, time.Hour: 50 * time.Millisecond,
	} {
		if got := lookGap(waited); got != want {
			t.Errorf("after %v: %v, want %v", waited, got, want)
		}
	}
}

// The pause before a look put off ends at the poll, just before the caller's
// deadline, and with the caller's ctx, whichever comes first.
func TestThePauseBeforeALookEndsEarly(t *testing.T) {
	why := errors.New("the caller left")
	left, leave := context.WithCancelCause(t.Context())
	leave(why)
	for name, c := range map[string]struct {
		ctx  context.Context
		d    time.Duration
		poll <-chan time.Time
		want error
	}{
		"at the poll":                        {ctx: t.Context(), d: time.Hour, poll: closed()},
		"at the last look":                   {ctx: atItsEnd{left}, d: time.Hour},
		"with the ctx":                       {ctx: left, d: time.Hour, want: why},
		"at once, with no time left to wait": {ctx: t.Context()},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ended := make(chan error, 1)
			go func() { ended <- pause(c.ctx, c.d, c.poll) }()
			select {
			case err := <-ended:
				if !errors.Is(err, c.want) {
					t.Errorf("the pause ended with %v, want %v", err, c.want)
				}
			case <-time.After(30 * time.Second):
				t.Error("the pause did not end")
			}
		})
	}
}

// atItsEnd is a ctx whose deadline is as near as the last look before it. Around
// a ctx that is over it tells a pause that ends at once, for that look, from one
// that waits up to the deadline.
type atItsEnd struct{ context.Context }

func (atItsEnd) Deadline() (time.Time, bool) { return time.Now().Add(lastLook), true }

// numberOptions sets each number of an engine's options, by its field in options.
// An app passes its own settings through, and one that is not set is 0.
var numberOptions = map[string]func(n int) Option{
	"grace":           func(n int) Option { return Grace(time.Duration(n)) },
	"giveBack":        func(n int) Option { return GiveBackDelay(time.Duration(n)) },
	"maxReclaims":     func(n int) Option { return MaxReclaims(n) },
	"history.Records": func(n int) Option { return History(n, int64(n)) },
	"history.Bytes":   func(n int) Option { return History(n, int64(n)) },
	"poll":            func(n int) Option { return Poll(time.Duration(n)) },
	"lease":           func(n int) Option { return Lease(time.Duration(n)) },
	"keptKeys":        func(n int) Option { return KeptKeys(time.Duration(n)) },
	"retention":       func(n int) Option { return Retention(time.Duration(n)) },
}

// numberWorkerOptions is the same for workerOptions.
var numberWorkerOptions = map[string]func(n int) WorkerOption{
	"slots":      func(n int) WorkerOption { return Slots(n) },
	"liveWithin": func(n int) WorkerOption { return LiveWithin(time.Duration(n)) },
	"unserved":   func(n int) WorkerOption { return UnservedAfter(time.Duration(n)) },
}

// An option given 0, or less, is the option not given: the same settings
// reach the engine.
func TestZeroIsTheDefaultOfEveryOption(t *testing.T) {
	plain := New(nil, Node("n"))
	for field, opt := range numberOptions {
		for _, n := range []int{0, -1} {
			got := New(nil, Node("n"), opt(n)).opt
			got.log, got.codec = plain.opt.log, plain.opt.codec
			if !reflect.DeepEqual(got, plain.opt) {
				t.Errorf("%d for %s changes the settings:\n got %+v\nwant %+v", n, field, got, plain.opt)
			}
		}
	}
	want := plain.Worker().opt
	for field, opt := range numberWorkerOptions {
		for _, n := range []int{0, -1} {
			if got := plain.Worker(opt(n)).opt; !reflect.DeepEqual(got, want) {
				t.Errorf("%d for %s changes the worker's settings:\n got %+v\nwant %+v", n, field, got, want)
			}
		}
	}
}

// numbers are the fields of a struct that hold a number, by name, those of the
// structs in it with the name of theirs in front.
func numbers(v reflect.Value, in string, into map[string]int64) map[string]int64 {
	for i := range v.NumField() {
		name, f := in+v.Type().Field(i).Name, v.Field(i)
		switch {
		case f.CanInt():
			into[name] = f.Int()
		case f.Kind() == reflect.Struct:
			numbers(f, name+".", into)
		}
	}
	return into
}

// Every number of the settings has an option in the lists above, and that option
// sets it: a new number that is in neither list is told here.
func TestEveryNumberOptionIsChecked(t *testing.T) {
	const n = 7
	e := New(nil)
	fields := numbers(reflect.ValueOf(e.opt), "", map[string]int64{})
	for field := range fields {
		if opt := numberOptions[field]; opt == nil {
			t.Errorf("the option that sets %s is not checked with 0", field)
		} else if got := numbers(reflect.ValueOf(New(nil, opt(n)).opt), "", map[string]int64{})[field]; got != n {
			t.Errorf("the option listed for %s sets it to %d, want %d", field, got, n)
		}
	}
	ofWorker := numbers(reflect.ValueOf(e.Worker().opt), "", map[string]int64{})
	for field := range ofWorker {
		if opt := numberWorkerOptions[field]; opt == nil {
			t.Errorf("the worker's option that sets %s is not checked with 0", field)
		} else if got := numbers(reflect.ValueOf(e.Worker(opt(n)).opt), "", map[string]int64{})[field]; got != n {
			t.Errorf("the option listed for the worker's %s sets it to %d, want %d", field, got, n)
		}
	}
	if len(fields) != len(numberOptions) || len(ofWorker) != len(numberWorkerOptions) {
		t.Errorf("found %d and %d numbers in the settings, the lists have %d and %d", len(fields), len(ofWorker), len(numberOptions), len(numberWorkerOptions))
	}
}

// Logger takes the app's logger, and nil is silence.
func TestLoggerIsTheAppsOwn(t *testing.T) {
	var out strings.Builder
	New(nil, Logger(slog.New(slog.NewTextHandler(&out, nil)).With("app", "shop"))).logf(slog.LevelWarn, "claim failed", "node", "n")
	if got := out.String(); !strings.Contains(got, `level=WARN msg="claim failed" app=shop node=n`) {
		t.Errorf("logged %q", got)
	}
	if New(nil, Logger(nil)).opt.log.Enabled(t.Context(), slog.LevelError) {
		t.Error("with a nil logger an error is still written somewhere")
	}
}
