package admin

import (
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// Operation names one thing an Admin can do. The names are stable.
type Operation string

// The operations.
const (
	OpRuns           Operation = "runs"            // Runs, Failures, Changed
	OpRun            Operation = "run"             // Run: the row
	OpCalls          Operation = "calls"           // Run: its calls (the history)
	OpCancel         Operation = "cancel"          // Cancel
	OpCancelMatching Operation = "cancel-matching" // CancelMatching
	OpResume         Operation = "resume"          // Resume
	OpResumeMatching Operation = "resume-matching" // ResumeMatching
	OpReset          Operation = "reset"           // Reset
	OpPlanReset      Operation = "plan-reset"      // PlanReset
	OpMove           Operation = "move"            // Move
	OpSend           Operation = "send"            // Send
	OpPrune          Operation = "prune"           // Prune
	OpPause          Operation = "pause"           // Pause, Unpause, Paused
	OpQueues         Operation = "queues"          // Queues
	OpSchedules      Operation = "schedules"       // Schedules and their changes
	OpNodes          Operation = "nodes"           // Nodes
	OpVersions       Operation = "versions"        // Versions, Health
	OpFlowVersions   Operation = "flow-versions"   // FlowVersions, SetVersion
)

// needs is what each operation needs of the backend, beyond the 15 methods
// every backend has.
var needs = map[Operation][]engine.Capability{
	OpRuns:           {engine.CapQuery},
	OpRun:            nil,
	OpCalls:          {engine.CapView},
	OpCancel:         nil,
	OpCancelMatching: {engine.CapQuery},
	OpResume:         nil,
	OpResumeMatching: {engine.CapQuery},
	OpReset:          nil,
	OpPlanReset:      {engine.CapView},
	OpMove:           {engine.CapMove},
	OpSend:           nil,
	OpPrune:          {engine.CapPrune},
	OpPause:          {engine.CapPause},
	OpQueues:         {engine.CapQuery},
	OpSchedules:      {engine.CapSchedules},
	OpNodes:          {engine.CapNodes},
	OpVersions:       nil,
	OpFlowVersions:   {engine.CapFlowVersions},
}

// Operations lists every operation, in a fixed order.
var Operations = []Operation{
	OpRuns, OpRun, OpCalls, OpCancel, OpCancelMatching, OpResume, OpResumeMatching, OpReset, OpPlanReset,
	OpMove, OpSend, OpPrune, OpPause, OpQueues, OpSchedules, OpNodes, OpVersions, OpFlowVersions,
}

// abilities are the engine's optional abilities, in a fixed order.
var abilities = []engine.Capability{
	engine.CapQuery, engine.CapView, engine.CapMove, engine.CapMoveMatching, engine.CapLive, engine.CapAcquire,
	engine.CapNodes, engine.CapFlowVersions, engine.CapLimits, engine.CapPause, engine.CapPrune, engine.CapSchedules,
	engine.CapTx, engine.CapQueue, engine.CapPriority, engine.CapLabels,
}

// UnsupportedError refuses an operation the backend has no ability for. It
// matches workflow.ErrUnsupported.
type UnsupportedError struct {
	Operation Operation
	Missing   engine.Capability
}

func (e *UnsupportedError) Error() string {
	return fmt.Sprintf("admin: %s needs the backend's %q ability, which this backend does not have", e.Operation, e.Missing)
}

// Unwrap returns workflow.ErrUnsupported.
func (e *UnsupportedError) Unwrap() error { return workflow.ErrUnsupported }

// Supports reports whether the backend can do op, and the first ability it
// lacks when it cannot.
func (a *Admin) Supports(op Operation) (bool, engine.Capability) {
	for _, c := range needs[op] {
		if !a.eng.Has(c) {
			return false, c
		}
	}
	return true, ""
}

// need refuses op when the backend lacks an ability it needs.
func (a *Admin) need(op Operation) error {
	if ok, c := a.Supports(op); !ok {
		return &UnsupportedError{Operation: op, Missing: c}
	}
	return nil
}

// Features are the backend's abilities and the operations they allow.
type Features struct {
	Abilities  []Ability       `json:"abilities"`
	Operations []OperationInfo `json:"operations"`
	Payloads   bool            `json:"payloads"` // inputs and outputs are shown
	Labels     bool            `json:"labels"`   // run labels are shown
	// Backend is the author-facing summary the engine gives (Engine.Features,
	// design 8.2): schedules, zones, a transactional start, history.
	Backend journal.Features `json:"backend"`
}

// Ability is one optional ability of the backend.
type Ability struct {
	Name engine.Capability `json:"name"`
	Has  bool              `json:"has"`
}

// OperationInfo says whether an operation can run, and what it lacks.
type OperationInfo struct {
	Operation Operation         `json:"operation"`
	Supported bool              `json:"supported"`
	Missing   engine.Capability `json:"missing,omitempty"`
}

// Features lists the backend's abilities and every operation.
func (a *Admin) Features() Features {
	f := Features{Payloads: a.opt.payloads, Labels: a.opt.labels, Backend: a.eng.Features()}
	for _, c := range abilities {
		f.Abilities = append(f.Abilities, Ability{Name: c, Has: a.eng.Has(c)})
	}
	for _, op := range Operations {
		ok, c := a.Supports(op)
		f.Operations = append(f.Operations, OperationInfo{Operation: op, Supported: ok, Missing: c})
	}
	return f
}
