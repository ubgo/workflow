package backendtest

import (
	"testing"

	"github.com/ubgo/workflow/engine/backend"
)

var abilityCases = []testCase{
	{"abilities/a-claimed-ability-has-its-methods", claimedAbilities},
}

// withMethods are the abilities an interface goes with. The others (queue,
// priority, labels) are a claim alone.
var withMethods = []backend.Capability{
	backend.CapLive, backend.CapMove, backend.CapView, backend.CapQuery, backend.CapNodes,
	backend.CapFlowVersions, backend.CapMoveMatching, backend.CapLimits, backend.CapPause,
	backend.CapPrune, backend.CapSchedules, backend.CapTx, backend.CapNotify, backend.CapNeeds,
}

// claimedAbilities: a backend that says it has an ability has its methods.
// backend.Has answers no for one that does not, so every case of that ability
// is skipped, and only this one tells its author.
func claimedAbilities(t *testing.T, h Harness) {
	be, _ := newBackend(t, h)
	says, ok := be.(backend.Abilities)
	if !ok {
		t.Skip("the backend claims nothing: its methods speak for it")
	}
	for _, c := range withMethods {
		if says.Has(c) && !backend.Implements(be, c) {
			t.Errorf("the backend says it has %q and lacks the methods of its interface", c)
		}
	}
}
