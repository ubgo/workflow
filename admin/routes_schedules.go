package admin

import "net/http"

func (h *handler[P]) schedules(w http.ResponseWriter, r *http.Request) {
	if !h.authorize(w, r, ActionListSchedules, Resource{}) {
		return
	}
	s, err := h.a.Schedules(r.Context())
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.answer(w, r, http.StatusOK, map[string]any{"schedules": s})
}

func (h *handler[P]) schedule(w http.ResponseWriter, r *http.Request) {
	flow, name := r.PathValue("flow"), r.PathValue("name")
	if !h.authorize(w, r, ActionShowSchedule, Resource{Flow: flow, Schedule: name}) {
		return
	}
	s, err := h.a.Schedule(r.Context(), flow, name)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.answer(w, r, http.StatusOK, s)
}

func (h *handler[P]) pauseSchedule(action Action, paused bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		flow, name := r.PathValue("flow"), r.PathValue("name")
		if !h.authorize(w, r, action, Resource{Flow: flow, Schedule: name}) {
			return
		}
		var empty struct{}
		if !readJSON(w, r, &empty) {
			return
		}
		if err := h.a.PauseSchedule(r.Context(), flow, name, paused); err != nil {
			h.fail(w, r, err)
			return
		}
		h.answer(w, r, http.StatusOK, map[string]bool{"ok": true})
	}
}

func (h *handler[P]) triggerSchedule(w http.ResponseWriter, r *http.Request) {
	flow, name := r.PathValue("flow"), r.PathValue("name")
	if !h.authorize(w, r, ActionTriggerSchedule, Resource{Flow: flow, Schedule: name}) {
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
	if !h.authorize(w, r, ActionDeleteSchedule, Resource{Flow: flow, Schedule: name}) {
		return
	}
	if err := h.a.DeleteSchedule(r.Context(), flow, name); err != nil {
		h.fail(w, r, err)
		return
	}
	h.answer(w, r, http.StatusOK, map[string]bool{"ok": true})
}
