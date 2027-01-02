package backend_test

import (
	"testing"

	"github.com/ubgo/workflow/engine/backend"
)

// A count below 0 asks for nothing, not for everything.
func TestUpTo(t *testing.T) {
	for n, want := range map[int]int{-10: 0, -1: 0, 0: 0, 1: 1, 500: 500} {
		if got := backend.UpTo(n); got != want {
			t.Errorf("UpTo(%d) = %d, want %d", n, got, want)
		}
	}
}
