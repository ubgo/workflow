package recordertest_test

import (
	"testing"

	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/recordertest"
)

// The test of a store: here of the one in memory. This example only compiles,
// since the suite needs the *testing.T of a test.
func ExampleStoreSuite() {
	testMyStore := func(t *testing.T) { // your TestMyStore
		recordertest.StoreSuite(t, func(*testing.T) recorder.Store {
			return recorder.NewMemoryStore()
		})
	}
	_ = testMyStore
}
