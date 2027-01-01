package admin

import (
	"net/http"

	"github.com/ubgo/workflow"
)

// routes registers every route.
func (h *handler[P]) routes() {
	m := h.mux
	m.HandleFunc("GET /features", read(h, ActionFeatures, noResource, h.features))
	m.HandleFunc("GET /runs", h.list(ActionListRuns, nil))
	m.HandleFunc("GET /failures", h.list(ActionListFailures, []workflow.RunStatus{workflow.StatusFailed}))
	m.HandleFunc("GET /changed", h.list(ActionListChanged, []workflow.RunStatus{workflow.StatusChanged}))
	m.HandleFunc("GET /runs/{id}", h.showRun)
	m.HandleFunc("GET /runs/{id}/reset-points", h.resetPoints)
	m.HandleFunc("GET /runs/{id}/reset-plan", h.planReset)
	m.HandleFunc("POST /runs/{id}/reset", h.resetRun)
	m.HandleFunc("POST /runs/{id}/cancel", h.runOp(ActionCancelRun, h.a.Cancel))
	m.HandleFunc("POST /runs/{id}/resume", h.runOp(ActionResumeRun, h.a.Resume))
	m.HandleFunc("POST /runs/{id}/move", h.moveRun)
	m.HandleFunc("POST /runs/{id}/send", h.send)
	m.HandleFunc("POST /runs/cancel", h.bulk(ActionCancelRuns, liveStatuses, h.a.cancelMatching))
	m.HandleFunc("POST /runs/resume", h.bulk(ActionResumeRuns, resumable, h.a.resumeMatching))
	m.HandleFunc("POST /runs/prune", h.prune)
	m.HandleFunc("GET /pauses", read(h, ActionListPauses, noResource, h.pauses))
	m.HandleFunc("POST /pause", h.pause(ActionPause, h.a.Pause))
	m.HandleFunc("POST /resume", h.pause(ActionUnpause, h.a.Unpause))
	m.HandleFunc("GET /queues", read(h, ActionQueues, noResource, h.queues))
	m.HandleFunc("GET /schedules", read(h, ActionListSchedules, noResource, h.schedules))
	m.HandleFunc("GET /schedules/{flow}/{name}", read(h, ActionShowSchedule, scheduleResource, h.schedule))
	m.HandleFunc("POST /schedules/{flow}/{name}/pause", h.scheduleOp(ActionPauseSchedule, h.a.PauseSchedule))
	m.HandleFunc("POST /schedules/{flow}/{name}/resume", h.scheduleOp(ActionResumeSchedule, h.a.ResumeSchedule))
	m.HandleFunc("POST /schedules/{flow}/{name}/trigger", h.triggerSchedule)
	m.HandleFunc("DELETE /schedules/{flow}/{name}", h.deleteSchedule)
	m.HandleFunc("GET /nodes", read(h, ActionListNodes, noResource, h.nodes))
	m.HandleFunc("GET /versions", read(h, ActionVersions, noResource, h.versions))
	m.HandleFunc("GET /flows/{flow}/version", read(h, ActionShowFlowVersion, flowResource, h.flowVersion))
	m.HandleFunc("POST /flows/{flow}/version", h.setFlowVersion)
	m.HandleFunc("GET /health", read(h, ActionHealth, noResource, h.health))
	m.HandleFunc("GET /{$}", h.uiRedirect)
	m.HandleFunc("GET /ui", h.uiRedirect)
	m.HandleFunc("GET /ui/{$}", h.uiFile)
	m.HandleFunc("GET /ui/{file}", h.uiFile)
	m.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, http.StatusNotFound, CodeNotFound, "no such route")
	})
}

// read serves a route that reads one thing and shows it as it is: Authorize is
// asked about the action on the resource that the path names, and only then
// get reads.
func read[P, T any](h *handler[P], action Action, resource func(*http.Request) Resource, get func(*http.Request) (T, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !h.authorize(w, r, action, resource(r)) {
			return
		}
		v, err := get(r)
		if err != nil {
			h.fail(w, r, err)
			return
		}
		h.answer(w, r, http.StatusOK, v)
	}
}

// noResource is for a route whose path names nothing.
func noResource(*http.Request) Resource { return Resource{} }

// scheduleResource is the schedule that a route's path names.
func scheduleResource(r *http.Request) Resource {
	return Resource{Flow: r.PathValue("flow"), Schedule: r.PathValue("name")}
}

// flowResource is the flow that a route's path names.
func flowResource(r *http.Request) Resource { return Resource{Flow: r.PathValue("flow")} }
