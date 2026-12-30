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
	ActionFeatures        Action = "features.read"     // GET  /features
	ActionListRuns        Action = "runs.list"         // GET  /runs
	ActionListFailures    Action = "failures.list"     // GET  /failures
	ActionListChanged     Action = "changed.list"      // GET  /changed
	ActionShowRun         Action = "runs.show"         // GET  /runs/{id}
	ActionPlanReset       Action = "runs.plan_reset"   // GET  /runs/{id}/reset-plan
	ActionResetRun        Action = "runs.reset"        // POST /runs/{id}/reset
	ActionCancelRun       Action = "runs.cancel"       // POST /runs/{id}/cancel
	ActionResumeRun       Action = "runs.resume"       // POST /runs/{id}/resume
	ActionMoveRun         Action = "runs.move"         // POST /runs/{id}/move
	ActionSend            Action = "runs.send"         // POST /runs/{id}/send
	ActionCancelRuns      Action = "runs.cancel_all"   // POST /runs/cancel
	ActionResumeRuns      Action = "runs.resume_all"   // POST /runs/resume
	ActionPruneRuns       Action = "runs.prune"        // POST /runs/prune
	ActionListPauses      Action = "pauses.list"       // GET  /pauses
	ActionPause           Action = "pauses.create"     // POST /pause
	ActionUnpause         Action = "pauses.delete"     // POST /resume
	ActionQueues          Action = "queues.list"       // GET  /queues
	ActionListSchedules   Action = "schedules.list"    // GET  /schedules
	ActionShowSchedule    Action = "schedules.show"    // GET  /schedules/{flow}/{name}
	ActionPauseSchedule   Action = "schedules.pause"   // POST /schedules/{flow}/{name}/pause
	ActionResumeSchedule  Action = "schedules.resume"  // POST /schedules/{flow}/{name}/resume
	ActionTriggerSchedule Action = "schedules.trigger" // POST /schedules/{flow}/{name}/trigger
	ActionDeleteSchedule  Action = "schedules.delete"  // DELETE /schedules/{flow}/{name}
	ActionListNodes       Action = "nodes.list"        // GET  /nodes
	ActionVersions        Action = "versions.list"     // GET  /versions
	ActionShowFlowVersion Action = "flows.version"     // GET  /flows/{flow}/version
	ActionSetFlowVersion  Action = "flows.set_version" // POST /flows/{flow}/version
	ActionHealth          Action = "health.read"       // GET  /health
	// ActionUI is loading the UI's page and files. The UI's data comes from
	// the routes above, each authorized with its own action, so a caller
	// allowed only ActionUI sees an empty page.
	ActionUI Action = "ui.read" // GET /, GET /ui/, GET /ui/{file}
)

// Actions lists every action, so a test or a permission screen can walk
// them.
var Actions = []Action{
	ActionFeatures, ActionListRuns, ActionListFailures, ActionListChanged, ActionShowRun, ActionPlanReset, ActionResetRun,
	ActionCancelRun, ActionResumeRun, ActionMoveRun, ActionSend, ActionCancelRuns, ActionResumeRuns, ActionPruneRuns,
	ActionListPauses, ActionPause, ActionUnpause, ActionQueues, ActionListSchedules, ActionShowSchedule, ActionPauseSchedule,
	ActionResumeSchedule, ActionTriggerSchedule, ActionDeleteSchedule, ActionListNodes, ActionVersions, ActionShowFlowVersion,
	ActionSetFlowVersion, ActionHealth, ActionUI,
}

// ReadOnly reports whether the action only reads. An Authorize that gives
// some people a read-only view allows exactly these.
func (a Action) ReadOnly() bool {
	switch a {
	case ActionFeatures, ActionListRuns, ActionListFailures, ActionListChanged, ActionShowRun, ActionPlanReset,
		ActionListPauses, ActionQueues, ActionListSchedules, ActionShowSchedule, ActionListNodes, ActionVersions,
		ActionShowFlowVersion, ActionHealth, ActionUI:
		return true
	}
	return false
}

// Resource is what an action is about. The fields the action uses are set;
// the others are zero.
type Resource struct {
	Run        workflow.RunID        // a run's actions
	Labels     map[string]string     // a run's labels on a run's actions (nil when the run was not found)
	Query      *backend.RunQuery     // the lists and the bulk actions: scope a caller by flow or label here
	DryRun     bool                  // a bulk action that only counts
	Reset      *journal.ResetRequest // ActionPlanReset, ActionResetRun
	Version    int                   // ActionMoveRun
	Signal     string                // ActionSend
	Pause      *backend.PauseTarget  // ActionPause, ActionUnpause; nil when the body is bad (the request then gets 400). An empty target is the default queue, which every tenant shares, so decide on it explicitly.
	Flow       string                // a run's flow on a run's actions, a schedule's flow, or the flow of a version action
	Schedule   string                // a schedule's name
	SetVersion *SetVersion           // ActionSetFlowVersion
	Before     time.Time             // ActionPruneRuns: runs that ended before it
	Limit      int                   // ActionPruneRuns: at most this many
	File       string                // ActionUI
}

// Request is one HTTP call as Authorize sees it. P is the app's own
// principal type, whatever Identify returns.
type Request[P any] struct {
	Who      P
	Action   Action
	Resource Resource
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
