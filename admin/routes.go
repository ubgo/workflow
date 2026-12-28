package admin

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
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
	m.HandleFunc("POST /runs/cancel", h.bulk(ActionCancelRuns, liveStatuses, h.a.CancelMatching))
	m.HandleFunc("POST /runs/resume", h.bulk(ActionResumeRuns, resumable, h.a.ResumeMatching))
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

func (h *handler[P]) features(w http.ResponseWriter, r *http.Request) {
	if !h.authorize(w, r, ActionFeatures, Resource{}) {
		return
	}
	h.answer(w, r, http.StatusOK, h.a.Features())
}

// queryOf reads a run filter from the URL: flow, status (repeated or comma
// separated), label=key=value (repeated), after, limit.
func queryOf(v url.Values) (engine.RunQuery, string) {
	q := engine.RunQuery{Flow: v.Get("flow"), After: workflow.RunID(v.Get("after"))}
	for _, s := range v["status"] {
		for _, one := range strings.Split(s, ",") {
			if one = strings.TrimSpace(one); one != "" {
				st := workflow.RunStatus(one)
				if !knownStatus(st) {
					return q, "unknown status " + strconv.Quote(one)
				}
				q.Statuses = append(q.Statuses, st)
			}
		}
	}
	for _, l := range v["label"] {
		k, val, ok := strings.Cut(l, "=")
		if !ok || k == "" || val == "" {
			return q, "a label filter is key=value, both not empty"
		}
		if q.Labels == nil {
			q.Labels = map[string]string{}
		}
		q.Labels[k] = val
	}
	if s := v.Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 0 {
			return q, "limit is a count"
		}
		q.Limit = n
	}
	return q, ""
}

// knownStatus reports whether s is a run status a query can name.
func knownStatus(s workflow.RunStatus) bool {
	switch s {
	case workflow.StatusQueued, workflow.StatusRunning, workflow.StatusWaiting, workflow.StatusDone, workflow.StatusFailed,
		workflow.StatusChanged, workflow.StatusCancelled:
		return true
	}
	return false
}

// list serves a page of runs; fixed, when set, replaces the status filter,
// and a status in the URL is then not read at all (the route ignores it,
// so it is not refused either).
func (h *handler[P]) list(action Action, fixed []workflow.RunStatus) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		v := r.URL.Query()
		if fixed != nil {
			v.Del("status")
		}
		q, bad := queryOf(v)
		if fixed != nil {
			q.Statuses = slices.Clone(fixed)
		}
		q.Limit = limitOf(q.Limit) // Authorize sees the limit Runs applies
		if !h.authorize(w, r, action, Resource{Query: &q}) {
			return
		}
		if bad != "" {
			badRequest(w, bad)
			return
		}
		p, err := h.a.Runs(r.Context(), q)
		if err != nil {
			h.fail(w, r, err)
			return
		}
		self := make([]workflow.RunID, len(p.Runs))
		for i, run := range p.Runs {
			self[i] = run.ID
		}
		h.answer(w, r, http.StatusOK, p, self...)
	}
}

func (h *handler[P]) showRun(w http.ResponseWriter, r *http.Request) {
	id := workflow.RunID(r.PathValue("id"))
	res, ok := h.runResource(w, r, id)
	if !ok || !h.authorize(w, r, ActionShowRun, res) {
		return
	}
	var page CallPage
	for k, dst := range map[string]*int{"calls_from": &page.From, "calls_limit": &page.Limit} {
		if v := r.URL.Query().Get(k); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n < 0 {
				badRequest(w, k+" is not a count")
				return
			}
			*dst = n
		}
	}
	d, err := h.a.RunWith(r.Context(), id, page)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	f := h.otherRuns(r, id)
	f.detail(&d)
	writeJSON(w, http.StatusOK, f.clean(d))
}

// resetBody is a reset's options, as the API takes them.
type resetBody struct {
	From            string   `json:"from"`
	NextKey         []string `json:"nextKey,omitempty"`
	KeepDone        bool     `json:"keepDone,omitempty"`
	KeepCompensated []string `json:"keepCompensated,omitempty"`
	DropSignals     bool     `json:"dropSignals,omitempty"`
	// Attempt and Generation, when set, are where the run was when the
	// reset was previewed (ResetPlan.Run): a run that moved on is 409.
	Attempt    int `json:"attempt,omitempty"`
	Generation int `json:"generation,omitempty"`
}

func (b resetBody) request() journal.ResetRequest {
	req := journal.ResetRequest{From: b.From, KeepDone: b.KeepDone, DropSignals: b.DropSignals}
	if len(b.NextKey) > 0 {
		req.NextKey = b.NextKey
	}
	// An empty list is passed as it came: the journal refuses it, as it
	// refuses a list that names nothing.
	if b.KeepCompensated != nil {
		req.KeepCompensated = b.KeepCompensated
	}
	return req
}

// planReset previews a reset; its options are in the URL: from, next_key
// and keep (repeated), keep_done and drop_signals (1 or true).
func (h *handler[P]) planReset(w http.ResponseWriter, r *http.Request) {
	id := workflow.RunID(r.PathValue("id"))
	v := r.URL.Query()
	b := resetBody{From: v.Get("from"), NextKey: v["next_key"], KeepCompensated: v["keep"], KeepDone: truthy(v.Get("keep_done")),
		DropSignals: truthy(v.Get("drop_signals"))}
	req := b.request()
	res, ok := h.runResource(w, r, id)
	if !ok {
		return
	}
	res.Reset = &req
	if !h.authorize(w, r, ActionPlanReset, res) {
		return
	}
	p, err := h.a.PlanReset(r.Context(), id, req)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	f := h.otherRuns(r, id)
	f.plan(&p)
	writeJSON(w, http.StatusOK, f.clean(p))
}

func truthy(s string) bool { return s == "1" || s == "true" }

func (h *handler[P]) resetRun(w http.ResponseWriter, r *http.Request) {
	id := workflow.RunID(r.PathValue("id"))
	var b resetBody
	if !readJSON(w, r, &b) {
		return
	}
	req := b.request()
	res, ok := h.runResource(w, r, id)
	if !ok {
		return
	}
	res.Reset = &req
	if !h.authorize(w, r, ActionResetRun, res) {
		return
	}
	if err := h.a.ResetAt(r.Context(), id, req, RunAt{Attempt: b.Attempt, Generation: b.Generation}); err != nil {
		h.fail(w, r, err)
		return
	}
	h.done(w, r, res)
}

// runResource is the resource of a run's action: its id, flow and labels,
// so Authorize can scope a caller by flow or label. A run that does not
// exist gives the id alone (the action then fails on its own); any other
// lookup error is answered here and refuses the request, since a bare
// resource could pass a rule that refuses by flow or label.
func (h *handler[P]) runResource(w http.ResponseWriter, r *http.Request, id workflow.RunID) (Resource, bool) {
	res, err := h.resourceOf(r, id)
	if err != nil {
		h.fail(w, r, err)
		return res, false
	}
	return res, true
}

// resourceOf is runResource without the answer: a run that does not exist
// gives the id alone, any other lookup error is returned.
func (h *handler[P]) resourceOf(r *http.Request, id workflow.RunID) (Resource, error) {
	res := Resource{Run: id}
	if id == "" {
		return res, nil
	}
	row, err := h.a.eng.Get(r.Context(), workflow.RunRef{ID: id})
	if errors.Is(err, workflow.ErrNotFound) {
		return res, nil
	}
	if err != nil {
		return res, err
	}
	return resourceOfRow(id, row.Flow, row.Labels), nil
}

// resourceOfRow is a run's resource from its row's flow and labels.
func resourceOfRow(id workflow.RunID, flow string, labels map[string]string) Resource {
	return Resource{Run: id, Flow: flow, Labels: maps.Clone(labels)}
}

// done answers a run's change. The run as it is now is shown only when the
// caller may also see it (ActionShowRun); otherwise the answer is {ok}.
func (h *handler[P]) done(w http.ResponseWriter, r *http.Request, res Resource) {
	if !h.may(r, ActionShowRun, res) {
		h.answer(w, r, http.StatusOK, map[string]any{"ok": true})
		return
	}
	row, err := h.a.eng.Get(r.Context(), workflow.RunRef{ID: res.Run})
	if err != nil {
		h.answer(w, r, http.StatusOK, map[string]any{"ok": true})
		return
	}
	h.answer(w, r, http.StatusOK, map[string]any{"ok": true, "run": h.a.runOf(row)}, res.Run)
}

// runOp serves a run's change that takes no options.
func (h *handler[P]) runOp(action Action, op func(ctx context.Context, id workflow.RunID) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := workflow.RunID(r.PathValue("id"))
		res, ok := h.runResource(w, r, id)
		if !ok {
			return
		}
		if !h.authorize(w, r, action, res) {
			return
		}
		var empty struct{}
		if !readJSON(w, r, &empty) {
			return
		}
		if err := op(r.Context(), id); err != nil {
			h.fail(w, r, err)
			return
		}
		h.done(w, r, res)
	}
}

func (h *handler[P]) moveRun(w http.ResponseWriter, r *http.Request) {
	id := workflow.RunID(r.PathValue("id"))
	var b struct {
		Version int `json:"version"`
	}
	if !readJSON(w, r, &b) {
		return
	}
	res, ok := h.runResource(w, r, id)
	if !ok {
		return
	}
	res.Version = b.Version
	if !h.authorize(w, r, ActionMoveRun, res) {
		return
	}
	if err := h.a.Move(r.Context(), id, b.Version); err != nil {
		h.fail(w, r, err)
		return
	}
	h.done(w, r, res)
}

func (h *handler[P]) send(w http.ResponseWriter, r *http.Request) {
	id := workflow.RunID(r.PathValue("id"))
	var b struct {
		Signal     string          `json:"signal"`
		Value      json.RawMessage `json:"value,omitempty"`
		DeliveryID string          `json:"deliveryId,omitempty"`
	}
	if !readJSON(w, r, &b) {
		return
	}
	res, ok := h.runResource(w, r, id)
	if !ok {
		return
	}
	res.Signal = b.Signal
	if !h.authorize(w, r, ActionSend, res) {
		return
	}
	if err := h.a.Send(r.Context(), id, b.Signal, b.Value, b.DeliveryID); err != nil {
		h.fail(w, r, err)
		return
	}
	h.done(w, r, res)
}

// bulkBody is a bulk action's filter.
type bulkBody struct {
	Flow     string               `json:"flow,omitempty"`
	Statuses []workflow.RunStatus `json:"statuses,omitempty"`
	Labels   map[string]string    `json:"labels,omitempty"`
	Limit    int                  `json:"limit,omitempty"`
	DryRun   bool                 `json:"dryRun,omitempty"`
}

// bulk serves a bulk action over the runs a filter matches.
//
// The query Authorize sees is the one the operation runs: a filter without
// statuses carries def (the statuses the operation picks then), and the
// limit is the one the operation applies.
func (h *handler[P]) bulk(action Action, def []workflow.RunStatus, op func(ctx context.Context, q engine.RunQuery, dryRun bool) (Bulk, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var b bulkBody
		if !readJSON(w, r, &b) {
			return
		}
		q := engine.RunQuery{Flow: b.Flow, Statuses: b.Statuses, Labels: b.Labels, Limit: limitOf(b.Limit)}
		if len(q.Statuses) == 0 {
			q.Statuses = slices.Clone(def)
		}
		if !h.authorize(w, r, action, Resource{Query: &q, DryRun: b.DryRun}) {
			return
		}
		for k, v := range q.Labels {
			if k == "" || v == "" {
				badRequest(w, "a label filter needs a key and a value: an empty one would match every run")
				return
			}
		}
		for _, s := range q.Statuses {
			if !knownStatus(s) {
				badRequest(w, "unknown status "+strconv.Quote(string(s)))
				return
			}
		}
		if b.Flow == "" && len(b.Statuses) == 0 && len(b.Labels) == 0 {
			badRequest(w, "a bulk action needs a filter: a flow, a status or a label")
			return
		}
		res, err := op(r.Context(), q, b.DryRun)
		if err != nil {
			// The counts so far go with the error: runs before it changed.
			var done *Bulk
			if res.Changed+res.Failed > 0 {
				done = &res
			}
			h.failWith(w, r, err, done)
			return
		}
		h.answer(w, r, http.StatusOK, res)
	}
}

func (h *handler[P]) prune(w http.ResponseWriter, r *http.Request) {
	var b struct {
		Before time.Time `json:"before"`
		Limit  int       `json:"limit"`
	}
	if !readJSON(w, r, &b) {
		return
	}
	if !h.authorize(w, r, ActionPruneRuns, Resource{Before: b.Before, Limit: b.Limit}) {
		return
	}
	n, err := h.a.Prune(r.Context(), b.Before, b.Limit)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.answer(w, r, http.StatusOK, map[string]int{"pruned": n})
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

func (h *handler[P]) pause(action Action, op func(ctx context.Context, t engine.PauseTarget) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var b Pausing
		if !readJSON(w, r, &b) {
			return
		}
		t := engine.PauseTarget{Queue: b.Queue, Flow: b.Flow}
		if !h.authorize(w, r, action, Resource{Pause: &t}) {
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
	// The run the caller just started is theirs to see.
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
	var b SetVersion
	if !readJSON(w, r, &b) {
		return
	}
	if !h.authorize(w, r, ActionSetFlowVersion, Resource{Flow: flow, SetVersion: &b}) {
		return
	}
	if err := h.a.SetVersion(r.Context(), flow, b, h.by(r)); err != nil {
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
