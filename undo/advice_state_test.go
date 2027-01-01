package undo_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// Each refusal tells a person how to go on. No resume and no reset takes a cancelled run, so of
// one that was cancelled none speaks of either. The table goes over every refusal times every
// status in which a run has stopped.
func TestEachAdviceFitsTheStateOfTheRun(t *testing.T) {
	change := func(r journal.Record, f func(*journal.Record)) journal.Record { f(&r); return r }
	charge := did("order", "charge", "done", 1)
	older := func(line *journal.PrunedStretch, recs ...journal.Record) []journal.Stretch {
		return []journal.Stretch{{Instance: "order", Generation: 1, Attempt: 1, Pruned: line, Records: recs}}
	}
	orders := map[string]func(v *journal.View) []journal.View{ // it changes the order, and has the runs below it
		"nobody knows whether it happened": func(v *journal.View) []journal.View {
			v.Records = []journal.Record{did("order", "charge", "?", 1)}
			return nil
		},
		"the same, without a key": func(v *journal.View) []journal.View {
			v.Records = []journal.Record{change(did("order", "charge", "?", 1), func(r *journal.Record) { r.Keyed, r.KeyUse = false, "" })}
			return nil
		},
		"finished, and no undo for it": func(v *journal.View) []journal.View {
			v.Records = []journal.Record{change(charge, func(r *journal.Record) { r.Action = "print" })}
			return nil
		},
		"its result is not kept": func(v *journal.View) []journal.View {
			v.Records = []journal.Record{change(charge, func(r *journal.Record) { r.Output = nil })}
			return nil
		},
		"its refund got no answer": func(v *journal.View) []journal.View {
			v.Records = []journal.Record{charge, giveBack("order", "charge", "?", 2)}
			return nil
		},
		"no codec opens it": func(v *journal.View) []journal.View {
			v.Records = []journal.Record{change(charge, func(r *journal.Record) { r.Codec = "sealed" })}
			return nil
		},
		"its history was deleted": func(v *journal.View) []journal.View {
			v.Attempt, v.Past = 2, older(&journal.PrunedStretch{Stood: true})
			return nil
		},
		"a generation is not there": func(v *journal.View) []journal.View {
			v.Generation = 2
			return nil
		},
		"a child is not kept": func(v *journal.View) []journal.View {
			pay := ended("pay")
			calls(v, "pay", &pay, 1)
			return nil
		},
		"nobody knows it of a child's call": func(v *journal.View) []journal.View {
			pay := ended("pay", did("pay", "charge", "?", 1))
			calls(v, "pay", &pay, 1)
			return []journal.View{pay}
		},
	}
	for name, change := range orders {
		for _, status := range []journal.RunStatus{journal.RunFailed, journal.RunDone, journal.RunChanged, journal.RunCancelled} {
			t.Run(name+", "+string(status), func(t *testing.T) {
				order := ended("order")
				below := change(&order)
				order.Status = status
				store := views{runs: map[journal.RunID]journal.View{"order": order}}
				for _, v := range below {
					store.runs[v.Run] = v
				}
				_, err := undo.Plan(context.Background(), store, "order", actions(t, act{name: "charge", keyed: true, book: &book{}}))
				if !errors.Is(err, undo.ErrNotCovered) && !errors.Is(err, undo.ErrNotOpened) {
					t.Fatalf("setting: undo.Plan refuses nothing: %v", err)
				}
				says := func(words string) bool { return strings.Contains(err.Error(), words) }
				if status != journal.RunCancelled {
					if !says("do not resume this run: start a new one, or reset with NextKey") {
						t.Errorf("the refusal does not say how to go on: %v", err)
					}
					return
				}
				if !says("start a new run") || slices.ContainsFunc([]string{"NextKey", "resume", "reset the run"}, says) {
					t.Errorf("the refusal has to offer a new run alone: %v", err)
				}
			})
		}
	}
}
