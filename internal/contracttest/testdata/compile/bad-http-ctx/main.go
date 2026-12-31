// A Ctx taken from an HTTP request: r.Context() is a plain context, so a saved call refuses it.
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

func main() {
	http.HandleFunc("/run", func(w http.ResponseWriter, r *http.Request) {
		_, _ = workflow.Run(r.Context(), "x", func(context.Context) (int, error) { return 1, nil })
	})
}
