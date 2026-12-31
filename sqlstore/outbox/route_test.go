package outbox

import (
	"context"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
)

// TestRouteRefusesAMissingRequiredField: an entry that an older program wrote lacks a
// field that is required today. The start would save its zero as if it was given, and
// the run would then act on it.
func TestRouteRefusesAMissingRequiredField(t *testing.T) {
	type order struct {
		ID    string `json:"id"`
		Cents int64  `json:"cents" workflow:"required"`
	}
	fl := workflow.Define("ship", func(_ workflow.Ctx, in order) (string, error) { return in.ID, nil })
	_, err := Target(fl).start(context.Background(), nil, []byte(`{"id":"a"}`), nil)
	if err == nil || !strings.Contains(err.Error(), "required field cents is missing") {
		t.Fatalf("the start of an entry without cents: %v", err)
	}
}
