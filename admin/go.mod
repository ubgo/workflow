module github.com/ubgo/workflow/admin

go 1.24.0

require github.com/ubgo/workflow v0.0.0

// The release drops the replace: the module then requires the tagged core.
replace github.com/ubgo/workflow => ../
