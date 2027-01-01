package admin

import (
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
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
	OpPlanReset      Operation = "plan-reset"      // PlanReset and ResetPoints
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

// operationTable is every operation, in the order Operations gives them, and
// what it needs of the backend beyond the methods every backend has.
var operationTable = []struct {
	op    Operation
	needs []backend.Capability
}{
	{OpRuns, []backend.Capability{backend.CapQuery}},
	{OpRun, nil},
	{OpCalls, []backend.Capability{backend.CapView}},
	{OpCancel, nil},
	{OpCancelMatching, []backend.Capability{backend.CapQuery}},
	{OpResume, nil},
	{OpResumeMatching, []backend.Capability{backend.CapQuery}},
	{OpReset, nil},
	{OpPlanReset, []backend.Capability{backend.CapView}},
	{OpMove, []backend.Capability{backend.CapMove}},
	{OpSend, nil},
	{OpPrune, []backend.Capability{backend.CapPrune}},
	{OpPause, []backend.Capability{backend.CapPause}},
	{OpQueues, []backend.Capability{backend.CapQuery}},
	{OpSchedules, []backend.Capability{backend.CapSchedules}},
	{OpNodes, []backend.Capability{backend.CapNodes}},
	{OpVersions, nil},
	{OpFlowVersions, []backend.Capability{backend.CapFlowVersions}},
}

// Operations lists every operation, in a fixed order.
var Operations = listOperations()

func listOperations() []Operation {
	out := make([]Operation, 0, len(operationTable))
	for _, row := range operationTable {
		out = append(out, row.op)
	}
	return out
}

// abilities are the engine's optional abilities, in a fixed order.
var abilities = []backend.Capability{
	backend.CapQuery, backend.CapView, backend.CapMove, backend.CapMoveMatching, backend.CapLive,
	backend.CapNodes, backend.CapFlowVersions, backend.CapLimits, backend.CapPause, backend.CapPrune, backend.CapSchedules,
	backend.CapTx, backend.CapQueue, backend.CapPriority, backend.CapLabels, backend.CapNeeds,
}

// UnsupportedError refuses an operation the backend has no ability for. It
// matches workflow.ErrUnsupported.
type UnsupportedError struct {
	Operation Operation          // what was asked for
	Missing   backend.Capability // the ability the backend lacks
}

// Error says which operation needs which ability.
func (e *UnsupportedError) Error() string {
	return fmt.Sprintf("admin: %s needs the backend's %q ability, which this backend does not have", e.Operation, e.Missing)
}

// Unwrap returns workflow.ErrUnsupported.
func (e *UnsupportedError) Unwrap() error { return workflow.ErrUnsupported }

// Supports reports whether the backend can do op, and the first ability it
// lacks when it cannot.
func (a *Admin) Supports(op Operation) (bool, backend.Capability) {
	for _, row := range operationTable {
		if row.op != op {
			continue
		}
		for _, c := range row.needs {
			if !a.eng.Has(c) {
				return false, c
			}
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
	Abilities  []Ability       `json:"abilities"`  // every optional ability, and whether the backend has it
	Operations []OperationInfo `json:"operations"` // every operation, and whether it can run here
	Payloads   bool            `json:"payloads"`   // inputs and outputs are shown
	Labels     bool            `json:"labels"`     // run labels are shown
	// Backend is the author-facing summary the engine gives (Engine.Features):
	// schedules, zones, a transactional start, history.
	Backend journal.Features `json:"backend"`
}

// Ability is one optional ability of the backend.
type Ability struct {
	Name backend.Capability `json:"name"` // the ability
	Has  bool               `json:"has"`  // the backend has it
}

// OperationInfo says whether an operation can run, and what it lacks.
type OperationInfo struct {
	Operation Operation          `json:"operation"`         // the operation
	Supported bool               `json:"supported"`         // it can run on this backend
	Missing   backend.Capability `json:"missing,omitempty"` // the first ability it lacks; "" when it can run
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
