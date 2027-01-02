package engine_test

import (
	"context"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
)

// onlyRead are the methods of an Engine that take a ctx and change nothing. A flow's Ctx
// is not refused there. A new method that changes something needs no row: it is checked.
var onlyRead = map[string]string{
	"CheckSends":  "reads what the workers accept",
	"Get":         "reads a run",
	"Idle":        "waits",
	"Info":        "reads a run",
	"Lacked":      "lists runs",
	"Nodes":       "lists workers",
	"OpenPayload": "opens bytes, with the ctx that a codec was handed",
	"Paused":      "lists pauses",
	"PlanReset":   "reads what a reset would do",
	"Query":       "lists runs",
	"Schedules":   "lists schedules",
	"Stranded":    "lists runs",
	"Unserved":    "lists runs",
	"Versions":    "lists runs",
	"Wait":        "waits",
}

// TestAnEngineRefusesAFlowsCtx: a method of the engine that changes something is not a
// saved call, so with a flow's own Ctx every pass would make it again. The run fails.
func TestAnEngineRefusesAFlowsCtx(t *testing.T) {
	eng := engine.New(memory.New())
	ctxType := reflect.TypeFor[context.Context]()
	et := reflect.TypeOf(eng)
	seen := map[string]bool{}
	for i := range et.NumMethod() {
		m := et.Method(i)
		if m.Type.NumIn() < 2 || m.Type.In(1) != ctxType {
			continue
		}
		seen[m.Name] = true
		if onlyRead[m.Name] != "" {
			continue
		}
		t.Run(m.Name, func(t *testing.T) {
			fl := workflow.Define("asks-its-engine", func(ctx workflow.Ctx, _ string) (string, error) {
				if _, err := workflow.Run(ctx, "one", func(context.Context) (int, error) { return 1, nil }); err != nil {
					return "", err
				}
				type key struct{}
				args := []reflect.Value{reflect.ValueOf(eng), reflect.ValueOf(context.WithValue(ctx, key{}, 1))}
				for j := 2; j < m.Type.NumIn(); j++ {
					args = append(args, reflect.Zero(m.Type.In(j)))
				}
				m.Func.Call(args)
				return "", nil
			})
			_, err := workflow.RunInline(t.Context(), fl, "")
			if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "it is not a saved call") {
				t.Errorf("Engine.%s with a flow's Ctx: %v; want ErrMisuse. If it changes nothing, give it a row in onlyRead", m.Name, err)
			}
		})
	}
	for name := range onlyRead {
		if !seen[name] {
			t.Errorf("onlyRead names %s, which is no method with a ctx", name)
		}
	}
}

// TestAPlainJobMayAskItsEngine: the body of a plain job is one call, so it may do what an
// action may, such as a job at night that prunes.
func TestAPlainJobMayAskItsEngine(t *testing.T) {
	r := newFakeRig(t)
	stop := backend.PauseTarget{Queue: "slow"}
	job := workflow.Define("closes-the-queue", func(ctx workflow.Ctx, _ in) (string, error) {
		return "closed", r.eng.Pause(ctx, stop)
	})
	if _, err := workflow.RunInline(r.ctx, job, in{ID: "x"}); err != nil {
		t.Fatal(err)
	}
	if on, err := r.eng.Paused(r.ctx); err != nil || len(on) != 1 || on[0] != stop {
		t.Errorf("paused: %v, %v; want %v", on, err, stop)
	}
}

// TestTheLowestPriorityIsRefused: a store that orders by the negated number would have
// math.MinInt first, since it has no negation.
func TestTheLowestPriorityIsRefused(t *testing.T) {
	r := newFakeRig(t)
	fl := workflow.Define("last-of-all", func(workflow.Ctx, in) (string, error) { return "", nil })
	if _, err := fl.Start(r.ctx, r.eng, in{ID: "x"}, workflow.Priority(math.MinInt)); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("Start with math.MinInt: %v, want ErrMisuse", err)
	}
	if _, err := r.eng.Start(r.ctx, workflow.StartRequest{Flow: fl.Name(), Version: 1, Input: []byte(`{}`), Priority: math.MinInt}); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("Engine.Start with math.MinInt: %v, want ErrMisuse", err)
	}
	if _, err := fl.Start(r.ctx, r.eng, in{ID: "y"}, workflow.Priority(math.MinInt+1)); err != nil {
		t.Errorf("Start with the lowest priority there is: %v", err)
	}
}
