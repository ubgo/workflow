package engine

import (
	"flag"

	"github.com/ubgo/workflow/journal"
)

// observer is the engine's observers as one, or nil. Each gets every notice:
// one that panics is passed over, and its panic raised after the last.
func (e *Engine) observer() journal.Observer {
	obs := e.opt.observers
	if len(obs) == 0 {
		return nil
	}
	return func(o journal.Observed) {
		var first any
		for _, f := range obs {
			if v := panicOf(f, o); v != nil && first == nil {
				first = v
			}
		}
		if first != nil {
			panic(first)
		}
	}
}

// panicOf calls an observer and returns the value it panicked with, or nil.
func panicOf(f journal.Observer, o journal.Observed) (v any) {
	defer func() { v = recover() }()
	f(o)
	return nil
}

// inTest reports whether this program is a test binary: there the goroutine
// check runs on every pass.
func inTest() bool { return flag.Lookup("test.v") != nil }
