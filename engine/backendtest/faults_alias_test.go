package backendtest_test

import (
	"bytes"
	"context"
	"maps"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// sharesErrors is a fault of one write: the errors in the changes it answers are
// the ones the store keeps. A row still has a copy.
func sharesErrors(write string) func(*memory.Backend) on {
	return func(*memory.Backend) on {
		held := map[workflow.RunID]*journal.SavedError{}
		return on{
			answered: func(method string, cs []journal.Change) {
				for _, c := range cs {
					if method == write && c.Err != nil {
						held[c.Run] = c.Err
					}
				}
			},
			row: func(r *backend.RunRow) {
				if e := held[r.ID]; e != nil {
					own := *e
					own.Type = bytes.Clone(e.Type)
					r.Err = &own
				}
			},
		}
	}
}

var aliasFaults = []fault{
	{"the store keeps the caller's input", []string{"memory/arguments-are-copied"}, func(*memory.Backend) on {
		held := map[workflow.RunID][]byte{}
		return on{newRun: func(r *backend.NewRun) { held[r.ID] = r.Input }, view: func(v *journal.View) { v.StartInput = held[v.Run] }}
	}},
	{"the store keeps the caller's limit keys", []string{"memory/arguments-are-copied"}, func(b *memory.Backend) on {
		var held []journal.LimitKey
		return on{
			admission: func(a *backend.Admission) { held = a.Keys },
			holding: func(ctx context.Context, key string) (int, backend.Limit, error) {
				n, l, err := b.Holding(ctx, key)
				if held != nil && !slices.ContainsFunc(held, func(k journal.LimitKey) bool { return k.Key == key }) {
					n = 0
				}
				return n, l, err
			},
		}
	}},
	{"the store keeps the caller's list of new keys", []string{"memory/arguments-are-copied"}, func(*memory.Backend) on {
		var held []string
		return on{
			resetting: func(r *journal.ResetRequest) { held = r.NextKey },
			view: func(v *journal.View) {
				if held != nil {
					v.Attempts[len(v.Attempts)-1].From = held[0]
				}
			},
		}
	}},
	{"the inputs of a view are the store's own", []string{"memory/answers-are-copies"}, func(*memory.Backend) on {
		var held map[string][]byte
		return on{view: func(v *journal.View) {
			if len(v.Inputs) == 0 {
				return
			}
			if held == nil {
				held = v.Inputs
			}
			v.Inputs = maps.Clone(held) // a map of its own, over the same bytes
		}}
	}},
	{"a Settle answers the error the store keeps", []string{"memory/changes-are-copies"}, sharesErrors("Settle")},
	{"a Cancel answers the error the store keeps", []string{"memory/changes-are-copies"}, sharesErrors("Cancel")},
	{"a Reset answers the error the store keeps", []string{"memory/changes-are-copies"}, sharesErrors("Reset")},
	{"a Claim answers the error the store keeps", []string{"memory/changes-are-copies"}, sharesErrors("Claim")},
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
