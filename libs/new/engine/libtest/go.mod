// Module libtest runs the L4 libraries on the real engine and the memory
// backend. The libraries are tested on the contract alone (design 9.1); this
// test-only module proves they also hold on a host, and is never released. It
// is a module of its own because it imports both the root module (engine,
// memory, undo, update) and the lib module (guard), and the root module may require
// nothing. The page of the admin module is held to the random lives here too.
module github.com/ubgo/workflow/engine/libtest

go 1.24.0

require (
	github.com/ubgo/workflow v0.0.0
	github.com/ubgo/workflow/admin v0.0.0
	github.com/ubgo/workflow/lib v0.0.0
)

replace (
	github.com/ubgo/workflow => ../../
	github.com/ubgo/workflow/admin => ../../admin
	github.com/ubgo/workflow/lib => ../../lib
)
