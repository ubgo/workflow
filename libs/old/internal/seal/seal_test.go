package seal_test

import (
	"testing"

	"github.com/ubgo/workflow/internal/seal"
)

func TestOrigin(t *testing.T) {
	if o := (seal.Origin{}); o.FromLibrary() || o.Dry() {
		t.Fatal("the zero Origin must be an outside caller's")
	}
	if o := seal.Library(false); !o.FromLibrary() || o.Dry() {
		t.Fatalf("Library(false) = %+v", o)
	}
	if o := seal.Library(true); !o.FromLibrary() || !o.Dry() {
		t.Fatalf("Library(true) = %+v", o)
	}
}
