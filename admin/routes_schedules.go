package admin

import (
	"context"
	"errors"
	"net/http"

	"github.com/ubgo/workflow/engine/backend"
)

// scheduleList is the answer of GET /schedules.
type scheduleList struct {
	Schedules []Schedule `json:"schedules"`
	Damaged   []string   `json:"damaged,omitempty"` // flow/name of those that cannot be read; the log says why
}

func (h *handler[P]) schedules(r *http.Request) (scheduleList, error) {
	s, err := h.a.Schedules(r.Context())
	var damaged *backend.DamagedSchedulesError
	if errors.As(err, &damaged) {
		h.cfg.log.Error("admin: schedules cannot be read", "err", err)
		return scheduleList{Schedules: s, Damaged: damaged.Names}, nil
	}
	return scheduleList{Schedules: s}, err
}

func (h *handler[P]) schedule(r *http.Request) (Schedule, error) {
	return h.a.Schedule(r.Context(), r.PathValue("flow"), r.PathValue("name"))
}

// scheduleOp serves a schedule's change that takes no options.
func (h *handler[P]) scheduleOp(action Action, op func(ctx context.Context, flow, name string) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		flow, name := r.PathValue("flow"), r.PathValue("name")
		if !h.authorize(w, r, action, scheduleResource(r)) {
			return
		}
		var empty struct{}
		if !readJSON(w, r, &empty) {
			return
		}
		if err := op(r.Context(), flow, name); err != nil {
			h.fail(w, r, err)
			return
		}
		h.answer(w, r, http.StatusOK, map[string]bool{"ok": true})
	}
}

func (h *handler[P]) triggerSchedule(w http.ResponseWriter, r *http.Request) {
	flow, name := r.PathValue("flow"), r.PathValue("name")
	if !h.authorize(w, r, ActionTriggerSchedule, scheduleResource(r)) {
		return
	}
	var empty struct{}
	if !readJSON(w, r, &empty) {
		return
	}
	ref, err := h.a.TriggerSchedule(r.Context(), flow, name)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	// The new run is named only to a caller who may see it.
	if _, ok := h.visibleRun(r, ref.ID); !ok {
		h.answer(w, r, http.StatusOK, map[string]any{"ok": true})
		return
	}
	h.answer(w, r, http.StatusOK, map[string]any{"ok": true, "run": ref.ID}, ref.ID)
}

func (h *handler[P]) deleteSchedule(w http.ResponseWriter, r *http.Request) {
	flow, name := r.PathValue("flow"), r.PathValue("name")
	if !h.authorize(w, r, ActionDeleteSchedule, scheduleResource(r)) {
		return
	}
	if err := h.a.DeleteSchedule(r.Context(), flow, name); err != nil {
		h.fail(w, r, err)
		return
	}
	h.answer(w, r, http.StatusOK, map[string]bool{"ok": true})
}
