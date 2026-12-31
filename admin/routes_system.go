package admin

import (
	"context"
	"net/http"

	"github.com/ubgo/workflow/engine/backend"
)

func (h *handler[P]) features(*http.Request) (Features, error) { return h.a.Features(), nil }

func (h *handler[P]) pauses(r *http.Request) (map[string]any, error) {
	ps, err := h.a.Paused(r.Context())
	return map[string]any{"paused": ps}, err
}

func (h *handler[P]) queues(r *http.Request) (QueueStats, error) {
	st, err := h.a.Queues(r.Context())
	return st, h.logDamaged(err)
}

func (h *handler[P]) nodes(r *http.Request) (map[string]any, error) {
	ns, err := h.a.Nodes(r.Context())
	return map[string]any{"nodes": ns}, err
}

func (h *handler[P]) versions(r *http.Request) (map[string]any, error) {
	vs, err := h.a.Versions(r.Context())
	return map[string]any{"versions": vs}, err
}

func (h *handler[P]) flowVersion(r *http.Request) (FlowVersions, error) {
	return h.a.FlowVersions(r.Context(), r.PathValue("flow"))
}

func (h *handler[P]) health(r *http.Request) (Health, error) { return h.a.Health(r.Context()) }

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
