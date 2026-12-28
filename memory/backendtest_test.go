package memory_test

import (
	"testing"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backendtest"
	"github.com/ubgo/workflow/memory"
)

func TestBackendConformance(t *testing.T) {
	backendtest.Suite(t, backendtest.Harness{New: func(t *testing.T, c clock.Clock) engine.Backend {
		return memory.New(memory.WithClock(c))
	}})
}
