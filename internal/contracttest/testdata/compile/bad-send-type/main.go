// Wrong signal type on Send: approval carries a Decision, the web app sends a bool.
package main

import (
	"context"

	workflow "github.com/ubgo/workflow"
)

type echo struct{}

func (echo) Name() string                                    { return "echo" }
func (echo) Run(_ context.Context, s string) (string, error) { return s, nil }

type Decision struct{ Approved bool }

var approval = workflow.NewSignal[Decision]("approval")

func main() {
	var h workflow.Host
	_ = workflow.Send(context.Background(), h, workflow.RunRef{Flow: "f", Key: "k"}, approval, true)
}
