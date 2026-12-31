package backendtest_test

import "github.com/ubgo/workflow/engine/backend"

var keyFaults = []fault{
	{"a retired key is not asked for", []string{"keys/a-new-hash-key-keeps-every-run"}, always(on{request: func(r *backend.ClaimRequest) {
		has := r.Holds
		r.Holds = func(need string) bool { return need != "hash:h1" && has(need) }
	}})},
}
