package backendtest_test

import (
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

var aliasFaults = []fault{
	{"the store keeps the caller's input", []string{"memory/arguments-are-copied"}, func(*memory.Backend) on {
		held := map[workflow.RunID][]byte{}
		return on{newRun: func(r *backend.NewRun) { held[r.ID] = r.Input }, view: func(v *journal.View) { v.StartInput = held[v.Run] }}
	}},
	{"a row is the store's own", []string{"memory/answers-are-copies"}, func(*memory.Backend) on {
		held := map[workflow.RunID][]journal.Waiting{}
		return on{row: func(r *backend.RunRow) {
			if len(r.Waits) == 0 {
				return
			}
			if held[r.ID] == nil {
				held[r.ID] = r.Waits
			}
			r.Waits = held[r.ID]
		}}
	}},
}
