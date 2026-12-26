// A Host made outside the module: nobody else can name the type that seals it.
package main

import (
	"context"

	"github.com/ubgo/workflow"
)

type host struct{}

func (host) Sealed(struct{}) {}
func (host) Start(context.Context, workflow.StartRequest) (workflow.RunRef, error) {
	return workflow.RunRef{}, nil
}
func (host) Deliver(context.Context, workflow.RunRef, workflow.Delivery) error { return nil }
func (host) Wait(context.Context, workflow.RunRef) (workflow.Outcome, error) {
	return workflow.Outcome{}, nil
}
func (host) Info(context.Context, workflow.RunRef) (workflow.RunInfo, error) {
	return workflow.RunInfo{}, nil
}
func (host) Cancel(context.Context, workflow.RunRef) error { return nil }

func main() { var _ workflow.Host = host{} }
