// A status read into a plain string and compared with a run's status: a typed Status does not mix with a string variable.
package main

import (
	"context"

	workflow "github.com/ubgo/workflow"
)

func main() {
	var h workflow.Handle[int]
	info, _ := h.Info(context.Background())
	want := "done"
	_ = info.Status == want
}
