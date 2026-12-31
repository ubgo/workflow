package backendtest_test

import (
	"github.com/ubgo/workflow/engine/backend"
)

var abilityFaults = []fault{
	{"a backend claims an ability without its methods", []string{"abilities/a-claimed-ability-has-its-methods"}, always(on{claims: backend.CapTx})},
}
