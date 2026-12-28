package engine

import (
	"flag"

	"github.com/ubgo/workflow/journal"
)

// observer is the engine's observers as one, or nil.
func (e *Engine) observer() journal.Observer {
	obs := e.opt.observers
	if len(obs) == 0 {
		return nil
	}
	return func(o journal.Observed) {
		for _, f := range obs {
			f(o)
		}
	}
}

// inTest reports whether this program is a test binary: there the goroutine
// check runs on every pass.
func inTest() bool { return flag.Lookup("test.v") != nil }
