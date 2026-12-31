package admin

import (
	"net/http"

	"github.com/ubgo/workflow"
)

// routes registers every route.
func (h *handler[P]) routes() {
	m := h.mux
	m.HandleFunc("GET /features", h.features)
	m.HandleFunc("GET /runs", h.list(ActionListRuns, nil))
	m.HandleFunc("GET /failures", h.list(ActionListFailures, []workflow.RunStatus{workflow.StatusFailed}))
	m.HandleFunc("GET /changed", h.list(ActionListChanged, []workflow.RunStatus{workflow.StatusChanged}))
	m.HandleFunc("GET /runs/{id}", h.showRun)
	m.HandleFunc("GET /runs/{id}/reset-plan", h.planReset)
	m.HandleFunc("POST /runs/{id}/reset", h.resetRun)
	m.HandleFunc("POST /runs/{id}/cancel", h.runOp(ActionCancelRun, h.a.Cancel))
	m.HandleFunc("POST /runs/{id}/resume", h.runOp(ActionResumeRun, h.a.Resume))
	m.HandleFunc("POST /runs/{id}/move", h.moveRun)
	m.HandleFunc("POST /runs/{id}/send", h.send)
	m.HandleFunc("POST /runs/cancel", h.bulk(ActionCancelRuns, liveStatuses, h.a.cancelMatching))
	m.HandleFunc("POST /runs/resume", h.bulk(ActionResumeRuns, resumable, h.a.resumeMatching))
	m.HandleFunc("POST /runs/prune", h.prune)
	m.HandleFunc("GET /pauses", h.pauses)
	m.HandleFunc("POST /pause", h.pause(ActionPause, h.a.Pause))
	m.HandleFunc("POST /resume", h.pause(ActionUnpause, h.a.Unpause))
	m.HandleFunc("GET /queues", h.queues)
	m.HandleFunc("GET /schedules", h.schedules)
	m.HandleFunc("GET /schedules/{flow}/{name}", h.schedule)
	m.HandleFunc("POST /schedules/{flow}/{name}/pause", h.pauseSchedule(ActionPauseSchedule, true))
	m.HandleFunc("POST /schedules/{flow}/{name}/resume", h.pauseSchedule(ActionResumeSchedule, false))
	m.HandleFunc("POST /schedules/{flow}/{name}/trigger", h.triggerSchedule)
	m.HandleFunc("DELETE /schedules/{flow}/{name}", h.deleteSchedule)
	m.HandleFunc("GET /nodes", h.nodes)
	m.HandleFunc("GET /versions", h.versions)
	m.HandleFunc("GET /flows/{flow}/version", h.flowVersion)
	m.HandleFunc("POST /flows/{flow}/version", h.setFlowVersion)
	m.HandleFunc("GET /health", h.health)
	m.HandleFunc("GET /{$}", h.uiRedirect)
	m.HandleFunc("GET /ui", h.uiRedirect)
	m.HandleFunc("GET /ui/{$}", h.uiFile)
	m.HandleFunc("GET /ui/{file}", h.uiFile)
	m.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, http.StatusNotFound, CodeNotFound, "no such route")
	})
}
