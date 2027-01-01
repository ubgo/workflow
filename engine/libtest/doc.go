// Package libtest runs the L4 libraries (lib/guard, undo, update) on the real engine
// with the memory backend. The libraries themselves are tested on the contract
// alone, since a library may not import the engine; the tests that need a real
// host live here, in a test-only module that sits above both. So does the test of what
// the page of a run advises (admin). Nothing imports this package.
package libtest
