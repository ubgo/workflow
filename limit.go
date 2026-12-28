package workflow

import (
	"fmt"
	"strings"

	"github.com/ubgo/workflow/journal"
)

// limit is one LimitBy: how many runs may hold a key at once.
type limit[In any] struct {
	max int
	key func(In) string
	limitSettings
}

type limitSettings struct{ release, skip bool }

// LimitOption is an option of LimitBy.
type LimitOption interface{ limitOpt(*limitSettings) }

type limitFunc func(*limitSettings)

func (f limitFunc) limitOpt(s *limitSettings) { f(s) }

// ReleaseWhileWaiting gives the slot back while the run waits: a sleep, a
// signal, a child, a retry backoff, a snooze. By default the slot is held to
// the end of the run.
func ReleaseWhileWaiting() LimitOption {
	return limitFunc(func(s *limitSettings) { s.release = true })
}

// SkipWhenFull creates no run when the limit is full: Start returns
// ErrSkipped. By default the run is queued.
func SkipWhenFull() LimitOption { return limitFunc(func(s *limitSettings) { s.skip = true }) }

// LimitBy returns a copy of the flow with a concurrency limit: at most max
// runs hold the slot named by key(in). Limits may be chained. A key is shared
// by every flow that computes the same string; a fixed one is a function that
// returns a constant. A flow that Calls itself under its own limit needs
// ReleaseWhileWaiting, or the child waits for its parent's slot for ever.
func (fl Flow[In, Out]) LimitBy(max int, key func(In) string, opts ...LimitOption) Flow[In, Out] {
	l := limit[In]{max: max, key: key}
	for _, o := range opts {
		o.limitOpt(&l.limitSettings)
	}
	if fl.d == nil {
		return fl
	}
	d := *fl.d
	if max < 1 || key == nil {
		d.refuse(fmt.Errorf("%w: flow %s: LimitBy needs a maximum of 1 or more and a key function", ErrMisuse, d.name))
	}
	fl.d = &d
	fl.limits = append(append([]limit[In]{}, fl.limits...), l)
	return fl
}

// skipsWhenFull reports whether a limit of the flow has SkipWhenFull: a
// host reads it as one of the flow's start settings.
func (fl Flow[In, Out]) skipsWhenFull() bool {
	for _, l := range fl.limits {
		if l.skip {
			return true
		}
	}
	return false
}

// LimitKeys implements Definition. A key may not start with "~": those are
// the library's own slots.
func (fl Flow[In, Out]) LimitKeys(input []byte) ([]journal.LimitKey, error) {
	if len(fl.limits) == 0 {
		return nil, nil
	}
	var in In
	if err := decodeSaved(input, &in); err != nil {
		return nil, decodeError("the run's input", "", writerOf[In](fl.Name(), fl.Version()), err)
	}
	out := make([]journal.LimitKey, 0, len(fl.limits))
	for _, l := range fl.limits {
		k, err := l.keyOf(in)
		if err != nil {
			return nil, fmt.Errorf("%w: flow %s: %w", ErrMisuse, fl.Name(), err)
		}
		if strings.HasPrefix(k, "~") {
			return nil, fmt.Errorf("%w: flow %s: limit key %q starts with \"~\", which is the library's", ErrMisuse, fl.Name(), k)
		}
		out = append(out, journal.LimitKey{Key: k, Max: l.max, ReleaseWhileWaiting: l.release, SkipWhenFull: l.skip})
	}
	return out, nil
}

// keyOf runs the author's key function, whose panic refuses the start.
func (l limit[In]) keyOf(in In) (k string, err error) {
	defer func() {
		if v := recover(); v != nil {
			err = panicError("in a LimitBy key function", v)
		}
	}()
	return l.key(in), nil
}
