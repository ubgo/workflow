// A Definition made outside the package.
package main

import (
	"context"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

type outsideDef struct{}

func (outsideDef) Name() string                                 { return "x" }
func (outsideDef) Err() error                                   { return nil }
func (outsideDef) Version() int                                 { return 1 }
func (outsideDef) UpgradeFrom() int                             { return 0 }
func (outsideDef) ContinueFrom() int                            { return 0 }
func (outsideDef) RetryPolicy() workflow.RetryPolicy            { return workflow.RetryPolicy{} }
func (outsideDef) JobRetry() workflow.RetryPolicy               { return workflow.RetryPolicy{} }
func (outsideDef) Accepts() []workflow.SignalInfo               { return nil }
func (outsideDef) LimitKeys([]byte) ([]journal.LimitKey, error) { return nil, nil }
func (outsideDef) CheckInput([]byte) error                      { return nil }
func (outsideDef) CheckSignal(string, []byte) error             { return nil }
func (outsideDef) Pass(context.Context, journal.PassRequest) journal.PassResult {
	return journal.PassResult{}
}

func main() { var _ workflow.Definition = outsideDef{} }
