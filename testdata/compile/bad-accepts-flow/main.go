// Accepts of a Flow does not compile: Named is a Signal only (fresh review
// 6, m5).
package main

import workflow "github.com/ubgo/workflow"

var other = workflow.Define("other", func(ctx workflow.Ctx, in string) (string, error) { return in, nil })

var _ = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) { return in, nil }, workflow.Accepts(other))

func main() {}
