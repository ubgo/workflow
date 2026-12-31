// Right programs: every typed call is used correctly, so this builds.
package main

import (
	"context"
	"net/http"

	workflow "github.com/ubgo/workflow"
)

type echo struct{}

func (echo) Name() string                                    { return "echo" }
func (echo) Run(_ context.Context, s string) (string, error) { return s, nil }

type Decision struct{ Approved bool }

var approval = workflow.NewSignal[Decision]("approval")

var flow = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	s, err := workflow.Do(ctx, "echo", echo{}, in)
	if err != nil {
		return "", err
	}
	d, err := workflow.Wait(ctx, "approval", approval)
	if err != nil || !d.Approved {
		return "", err
	}
	n, err := workflow.Run(ctx, "len", func(context.Context) (int, error) { return len(s), nil })
	_ = n
	return s, err
})

func main() {
	var h workflow.Host
	http.HandleFunc("/approve", func(w http.ResponseWriter, r *http.Request) {
		_ = workflow.Send(r.Context(), h, flow.Key("k"), approval, Decision{Approved: true})
	})
}
