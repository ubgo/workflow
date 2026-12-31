package contracttest

import (
	"context"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
)

// outlast returns once two passes, one after the other, were stopped, waited
// out the grace d for a branch that never ends, and gave up. Called when
// another pass with that grace has been stopped, it is the event that says that
// the other has had its whole grace too.
func outlast(d time.Duration) {
	never := make(chan struct{})
	defer close(never)
	for range 2 {
		ctx, stop := context.WithCancel(bg)
		fl := workflow.Define("reference", func(ctx workflow.Ctx, _ string) (string, error) {
			workflow.Go(ctx, func(workflow.Ctx) (string, error) { <-never; return "", nil })
			stop()
			return "", nil
		})
		began := time.Now()
		_, _ = workflow.RunInline(ctx, fl, "x", workflow.Grace(d))
		if took := time.Since(began); took < d {
			panic(fmt.Sprintf("the reference pass gave up after %v, before its grace of %v", took, d))
		}
	}
}
