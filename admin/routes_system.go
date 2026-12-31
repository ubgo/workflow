package admin

import (
	"context"
	"net/http"

	"github.com/ubgo/workflow/engine/backend"
)

func (h *handler[P]) features(w http.ResponseWriter, r *http.Request) {
	if !h.authorize(w, r, ActionFeatures, Resource{}) {
		return
	}
	h.answer(w, r, http.StatusOK, h.a.Features())
}

func (h *handler[P]) pauses(w http.ResponseWriter, r *http.Request) {
	if !h.authorize(w, r, ActionListPauses, Resource{}) {
		return
	}
	ps, err := h.a.Paused(r.Context())
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.answer(w, r, http.StatusOK, map[string]any{"paused": ps})
}

func (h *handler[P]) pause(action Action, op func(ctx context.Context, t backend.PauseTarget) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var b PauseState
		if !readJSON(w, r, &b) {
			return
		}
		t, bad := b.target()
		// A bad body reaches Authorize with no target: PauseTarget{} means
		// the default queue, so passing it would name the wrong target to
		// Authorize and to the audit.
		res := Resource{Pause: &t}
		if bad != nil {
			res.Pause = nil
		}
		if !h.authorize(w, r, action, res) {
			return
		}
		if bad != nil {
			badRequest(w, bad.Error())
			return
		}
		if err := op(r.Context(), t); err != nil {
			h.fail(w, r, err)
			return
		}
		h.answer(w, r, http.StatusOK, map[string]bool{"ok": true})
	}
}

func (h *handler[P]) queues(w http.ResponseWriter, r *http.Request) {
	if !h.authorize(w, r, ActionQueues, Resource{}) {
		return
	}
	st, err := h.a.Queues(r.Context())
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.answer(w, r, http.StatusOK, st)
}

func (h *handler[P]) nodes(w http.ResponseWriter, r *http.Request) {
	if !h.authorize(w, r, ActionListNodes, Resource{}) {
		return
	}
	ns, err := h.a.Nodes(r.Context())
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.answer(w, r, http.StatusOK, map[string]any{"nodes": ns})
}

func (h *handler[P]) versions(w http.ResponseWriter, r *http.Request) {
	if !h.authorize(w, r, ActionVersions, Resource{}) {
		return
	}
	vs, err := h.a.Versions(r.Context())
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.answer(w, r, http.StatusOK, map[string]any{"versions": vs})
}

func (h *handler[P]) flowVersion(w http.ResponseWriter, r *http.Request) {
	flow := r.PathValue("flow")
	if !h.authorize(w, r, ActionShowFlowVersion, Resource{Flow: flow}) {
		return
	}
	v, err := h.a.FlowVersions(r.Context(), flow)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.answer(w, r, http.StatusOK, v)
}

func (h *handler[P]) setFlowVersion(w http.ResponseWriter, r *http.Request) {
	flow := r.PathValue("flow")
	var b VersionChangeRequest
	if !readJSON(w, r, &b) {
		return
	}
	if !h.authorize(w, r, ActionSetFlowVersion, Resource{Flow: flow, SetVersion: &b}) {
		return
	}
	if err := h.a.SetVersion(r.Context(), flow, b, h.callerName(r)); err != nil {
		h.fail(w, r, err)
		return
	}
	h.answer(w, r, http.StatusOK, map[string]bool{"ok": true})
}

func (h *handler[P]) health(w http.ResponseWriter, r *http.Request) {
	if !h.authorize(w, r, ActionHealth, Resource{}) {
		return
	}
	hl, err := h.a.Health(r.Context())
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.answer(w, r, http.StatusOK, hl)
}
