// Retry on Call: a child's calls retry under the child's policy.
package main

import "github.com/ubgo/workflow"

func main() {
	child := workflow.Ref[int, int]("child")
	_ = workflow.Define("x", func(ctx workflow.Ctx, in int) (int, error) {
		return workflow.Call(ctx, "c", child, in, workflow.Retry(workflow.RetryPolicy{Attempts: 3}))
	})
}
