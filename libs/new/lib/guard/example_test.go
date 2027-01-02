package guard_test

import (
	"context"
	"errors"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/lib/guard"
)

// An app gives the guard to its engine: engine.InterceptStart(check). Here a
// function takes the place of the engine.
func ExampleRequireSource() {
	check := guard.RequireSource("web", "import")
	start := func(_ context.Context, req workflow.StartRequest) (workflow.RunRef, error) {
		fmt.Printf("%s starts from %q\n", req.Flow, req.Source)
		return workflow.RunRef{Flow: req.Flow, ID: "order-42"}, nil
	}

	for _, source := range []string{"web", "", "wbe"} {
		_, err := check(context.Background(), workflow.StartRequest{Flow: "order", Source: source}, start)
		if errors.Is(err, guard.ErrSource) {
			fmt.Printf("refused: source %q\n", source)
		}
	}
	// Output:
	// order starts from "web"
	// refused: source ""
	// refused: source "wbe"
}
