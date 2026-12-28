module github.com/ubgo/workflow/cli/e2e

go 1.24.0

require (
	github.com/ubgo/workflow v0.0.0
	github.com/ubgo/workflow/admin v0.0.0
	github.com/ubgo/workflow/cli v0.0.0
)

// This module is never released: it proves the command against the real
// admin handler, so the replaces stay.
replace (
	github.com/ubgo/workflow => ../../
	github.com/ubgo/workflow/admin => ../../admin
	github.com/ubgo/workflow/cli => ../
)
