module github.com/ubgo/workflow/sqlstore

go 1.25.0

require (
	github.com/ubgo/sqlb v0.1.20
	github.com/ubgo/sqlb/contrib/migrate v0.1.39
	github.com/ubgo/workflow v0.0.0
)

// The v0.3 core is not tagged yet: go.work supplies it inside this
// repository, and this line lets the module resolve on its own. It goes when
// the core is tagged, before this module is.
replace github.com/ubgo/workflow => ../

retract v0.2.4
