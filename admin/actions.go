package admin

import (
	"context"
	"net/http"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Action is what an HTTP request asks to do, as Authorize sees it. The names
// are stable, so an app can keep them in its own permission tables.
type Action string

// The actions, one per route.
const (
	ActionFeatures        Action = "features.read"     // read what the backend can do
	ActionListRuns        Action = "runs.list"         // list runs
	ActionListFailures    Action = "failures.list"     // list the failed runs
	ActionListChanged     Action = "changed.list"      // list the changed runs
	ActionShowRun         Action = "runs.show"         // read a run; it also decides whose links and rows a caller sees
	ActionPlanReset       Action = "runs.plan_reset"   // preview a reset, and list the calls to begin it at
	ActionResetRun        Action = "runs.reset"        // reset a run
	ActionCancelRun       Action = "runs.cancel"       // cancel a run
	ActionResumeRun       Action = "runs.resume"       // resume a failed or changed run
	ActionMoveRun         Action = "runs.move"         // pin a run to another version
	ActionSend            Action = "runs.send"         // send a run a signal
	ActionCancelRuns      Action = "runs.cancel_all"   // cancel the runs a filter matches
	ActionResumeRuns      Action = "runs.resume_all"   // resume the runs a filter matches
	ActionPruneRuns       Action = "runs.prune"        // delete ended runs
	ActionListPauses      Action = "pauses.list"       // list the pauses
	ActionPause           Action = "pauses.create"     // pause a queue or a flow
	ActionUnpause         Action = "pauses.delete"     // lift the pause of a queue or a flow
	ActionQueues          Action = "queues.list"       // count the live runs of each queue
	ActionListSchedules   Action = "schedules.list"    // list the schedules
	ActionShowSchedule    Action = "schedules.show"    // read a schedule
	ActionPauseSchedule   Action = "schedules.pause"   // pause a schedule
	ActionResumeSchedule  Action = "schedules.resume"  // let a paused schedule go on
	ActionTriggerSchedule Action = "schedules.trigger" // start a tick of a schedule now
	ActionDeleteSchedule  Action = "schedules.delete"  // delete a schedule
	ActionListNodes       Action = "nodes.list"        // list the worker processes
	ActionVersions        Action = "versions.list"     // count the live runs of each version
	ActionShowFlowVersion Action = "flows.version"     // read a flow's version setting and its log
	ActionSetFlowVersion  Action = "flows.set_version" // change a flow's version setting
	ActionHealth          Action = "health.read"       // ask whether the backend answers, and which runs nothing serves
	// ActionUI is loading the UI's page and files. The UI's data comes from
	// the other routes, each authorized with its own action, so a caller
	// allowed only ActionUI sees an empty page.
	ActionUI Action = "ui.read"
)

// actionTable is every action, in the order Actions gives them, and whether it
// only reads.
var actionTable = []struct {
	action   Action
	readOnly bool
}{
	{ActionFeatures, true},
	{ActionListRuns, true},
	{ActionListFailures, true},
	{ActionListChanged, true},
	{ActionShowRun, true},
	{ActionPlanReset, true},
	{ActionResetRun, false},
	{ActionCancelRun, false},
	{ActionResumeRun, false},
	{ActionMoveRun, false},
	{ActionSend, false},
	{ActionCancelRuns, false},
	{ActionResumeRuns, false},
	{ActionPruneRuns, false},
	{ActionListPauses, true},
	{ActionPause, false},
	{ActionUnpause, false},
	{ActionQueues, true},
	{ActionListSchedules, true},
	{ActionShowSchedule, true},
	{ActionPauseSchedule, false},
	{ActionResumeSchedule, false},
	{ActionTriggerSchedule, false},
	{ActionDeleteSchedule, false},
	{ActionListNodes, true},
	{ActionVersions, true},
	{ActionShowFlowVersion, true},
	{ActionSetFlowVersion, false},
	{ActionHealth, true},
	{ActionUI, true},
}

// Actions lists every action, so a test or a permission screen can walk
// them.
var Actions = listActions()

func listActions() []Action {
	out := make([]Action, 0, len(actionTable))
	for _, row := range actionTable {
		out = append(out, row.action)
	}
	return out
}

// ReadOnly reports whether the action only reads. An Authorize that gives
// some people a read-only view allows exactly these.
func (a Action) ReadOnly() bool {
	for _, row := range actionTable {
		if row.action == a {
			return row.readOnly
		}
	}
	return false
}

// Resource is what an action is about. The fields the action uses are set;
// the others are zero.
type Resource struct {
	Run     workflow.RunID        // a run's actions
	Labels  map[string]string     // a run's labels on a run's actions (nil when the run was not found)
	Query   *backend.RunQuery     // the lists and the bulk actions: scope a caller by flow or label here
	DryRun  bool                  // a bulk action that only counts
	Reset   *journal.ResetRequest // ActionPlanReset, ActionResetRun
	Version int                   // ActionMoveRun
	Signal  string                // ActionSend
	// Pause is of ActionPause and ActionUnpause; nil when the body is bad (the
	// request then gets 400). An empty target is the default queue, which every
	// tenant shares, so decide on it explicitly.
	Pause      *backend.PauseTarget
	Flow       string                // a run's flow on a run's actions, a schedule's flow, or the flow of a version action
	Schedule   string                // a schedule's name
	SetVersion *VersionChangeRequest // ActionSetFlowVersion
	Before     time.Time             // ActionPruneRuns: runs that ended before it
	Limit      int                   // ActionPruneRuns: at most this many
	File       string                // ActionUI
}

// Request is one HTTP call as Authorize sees it. P is the app's own
// principal type, whatever Identify returns.
type Request[P any] struct {
	Who      P        // the caller, as Identify returned it
	Action   Action   // what the caller asks to do
	Resource Resource // what the action is about
	// HTTP is the request, for headers Authorize needs. Its body may have
	// been read; do not read it.
	HTTP *http.Request
}

// Auth decides who may do what. Identify and Authorize are both required: a
// handler with either nil refuses every request with 403, so the zero Auth
// is closed.
type Auth[P any] struct {
	// Identify returns the caller of r (from a session cookie or a bearer
	// token). An error is anonymous: 401, before the request is read.
	Identify func(r *http.Request) (P, error)
	// Authorize allows req by returning nil. An error, or a panic, refuses
	// it with 403. It is asked before the body is read when the route alone
	// names the resource (a run's cancel and resume, a schedule's pause,
	// resume and trigger). When the Resource comes from the body (a filter,
	// a version, a signal, a pause target, a reset, a prune), the body is
	// read first, bounded by WithMaxBody, unknown fields refused, and a body
	// that does not decode is answered 400 and audited without an action.
	// Its ctx ends with the client's request, a read's also after
	// WithReadTimeout.
	Authorize func(ctx context.Context, req Request[P]) error
	// Name is how a caller is named in a flow's version log; nil: "admin".
	Name func(P) string
}
