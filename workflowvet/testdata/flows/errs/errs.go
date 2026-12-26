package errs

import (
	"context"

	"example.com/sdk"
	"github.com/ubgo/workflow"
)

type charge struct{}

func (charge) Name() string                                 { return "charge" }
func (charge) Run(context.Context, Wrapped) (string, error) { return "", nil }

type vendor struct{}

func (vendor) Name() string                                          { return "vendor" }
func (vendor) Run(context.Context, sdk.ChargeParams) (string, error) { return "", nil }

type Wrapped struct {
	Params []*sdk.ChargeParams
}

type Own struct {
	Hidden sdk.ChargeParams `json:"-"`
	Ref    workflow.RunRef
}

type own struct{}

func (own) Name() string                             { return "own" }
func (own) Run(context.Context, Own) (string, error) { return "", nil }

var child = workflow.Define("child", func(workflow.Ctx, string) (string, error) { return "", nil })

func inputs(ctx workflow.Ctx, _ string) (string, error) {
	_, _ = workflow.Do(ctx, "a", vendor{}, sdk.ChargeParams{}) // want "the input holds example.com/sdk.ChargeParams"
	_, _ = workflow.Do(ctx, "b", charge{}, Wrapped{})          // want "the input holds example.com/sdk.ChargeParams"
	//workflowvet:frozen checked with the replay gate at each upgrade
	_, _ = workflow.Do(ctx, "c", vendor{}, sdk.ChargeParams{})
	return workflow.Do(ctx, "d", own{}, Own{})
}

func spawns(ctx workflow.Ctx, ins []string) (string, error) {
	_, err := workflow.Spawn(ctx, "a", child, ins) // want "nobody waits on this Spawn's group"
	if err != nil {
		return "", err
	}
	g, err := workflow.Spawn(ctx, "b", child, ins) // want "nobody waits on this Spawn's group"
	if err != nil {
		return "", err
	}
	_ = g.Size()
	if _, err := workflow.Spawn(ctx, "c", child, ins, workflow.Detach()); err != nil {
		return "", err
	}
	if _, err := workflow.Spawn(ctx, "d", child, ins); err != nil { //workflowvet:cancel-at-close
		return "", err
	}
	read, err := workflow.Spawn(ctx, "e", child, ins)
	if err != nil {
		return "", err
	}
	_, err = workflow.Wait(ctx, "w", read.Done())
	return "", err
}
