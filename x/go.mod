// Module x holds packages with no promise: anything in it may change or go in any
// release, and no stable package imports it.
module github.com/ubgo/workflow/x

go 1.24.0

require github.com/ubgo/workflow v0.0.0

// The core is not tagged at v0.3 yet; the release tags it first and then
// requires that tag here, without this replace.
replace github.com/ubgo/workflow => ../
