package admin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// queryOf reads a run filter from the URL: flow, status (repeated or comma
// separated), label=key=value (repeated), after, limit.
func queryOf(v url.Values) (backend.RunQuery, string) {
	q := backend.RunQuery{Flow: v.Get("flow"), After: workflow.RunID(v.Get("after"))}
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
		if after, err := h.cfg.cursor.open(string(q.After)); err != nil && bad == "" {
			bad = err.Error()
		} else {
			q.After = after
		}
		if !h.authorize(w, r, action, Resource{Query: &q}) {
			return
		}
		if bad != "" {
			badRequest(w, bad)
			return
		}
		p, err := h.page(r, q)
		if err != nil {
			h.fail(w, r, err)
			return
		}
		self := make([]workflow.RunID, 0, len(p.Runs)+1)
		for _, run := range p.Runs {
			self = append(self, run.ID)
		}
		h.answer(w, r, http.StatusOK, p, append(self, p.Next)...)
	}
}

// page reads a page of the runs q matches that the caller may see
// (visible): a hidden row is left out. Up to MaxScan rows are read; a page
// may then be short, or empty with a next. Next is the last row read,
// always sealed (cursorSealer), so it never names a run, shown or hidden.
func (h *handler[P]) page(r *http.Request, q backend.RunQuery) (Page, error) {
	if err := h.a.need(OpRuns); err != nil {
		return Page{}, err
	}
	s, err := h.a.scan(r.Context(), q, limitOf(q.Limit), h.keep(r))
	if err != nil {
		return Page{}, err
	}
	_ = h.logDamaged(s.damaged.err())
	p := Page{Runs: make([]Run, 0, len(s.rows)), Damaged: s.damaged.count()}
	for _, row := range s.rows {
		p.Runs = append(p.Runs, h.a.runOf(row))
	}
	if s.more {
		if p.Next, err = h.cfg.cursor.seal(s.last); err != nil {
			return Page{}, err
		}
	}
	return p, nil
}

// logDamaged logs the runs that cannot be read, which the answer only counts, and
// returns nil for them. Any other error it returns.
func (h *handler[P]) logDamaged(err error) error {
	if damaged := (*backend.DamagedError)(nil); !errors.As(err, &damaged) {
		return err
	}
	h.cfg.log.Error("admin: runs cannot be read", "err", err)
	return nil
}

func (h *handler[P]) showRun(w http.ResponseWriter, r *http.Request) {
	id := workflow.RunID(r.PathValue("id"))
	if _, ok := h.runResource(w, r, id, ActionShowRun); !ok {
		return
	}
	var page CallPage
	for _, p := range []struct {
		name string
		to   *int
	}{{"calls_from", &page.From}, {"calls_limit", &page.Limit}} {
		if v := r.URL.Query().Get(p.name); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n < 0 {
				badRequest(w, p.name+" is not a count")
				return
			}
			*p.to = n
		}
	}
	d, err := h.a.RunWith(r.Context(), id, page)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	l := h.links(r, id)
	l.detail(&d)
	writeJSON(w, http.StatusOK, l.redactLinks(d))
}

// resetBody is a reset's options, as the API takes them.
type resetBody struct {
	From        string   `json:"from"`
	NextKey     []string `json:"nextKey,omitempty"`
	KeepDone    bool     `json:"keepDone,omitempty"`
	DropSignals bool     `json:"dropSignals,omitempty"`
	// Seen is the mark of the preview that the caller looked at (ResetPlan.Mark). A
	// reset without one is 400, and one whose preview has changed since is 409.
	Seen string `json:"seen,omitempty"`
	// Attempt and Generation, when set, are where the run was when the
	// reset was previewed (ResetPlan.Run): a run that moved on is 409.
	Attempt    int `json:"attempt,omitempty"`
	Generation int `json:"generation,omitempty"`
}

func (b resetBody) request() journal.ResetRequest {
	req := journal.ResetRequest{From: b.From, KeepDone: b.KeepDone, DropSignals: b.DropSignals, Seen: b.Seen}
	if len(b.NextKey) > 0 {
		req.NextKey = b.NextKey
	}
	return req
}

// resetPoints lists the calls at which a reset of a failed run may begin.
func (h *handler[P]) resetPoints(w http.ResponseWriter, r *http.Request) {
	id := workflow.RunID(r.PathValue("id"))
	if _, ok := h.runResource(w, r, id, ActionPlanReset); !ok {
		return
	}
	ps, err := h.a.ResetPoints(r.Context(), id)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	l := h.links(r, id)
	for i := range ps {
		ps[i].Why = l.redactIDs(ps[i].Why)
	}
	writeJSON(w, http.StatusOK, l.redactLinks(map[string]any{"points": ps}))
}

// planReset previews a reset; its options are in the URL: from, next_key
// (repeated), keep_done and drop_signals (1 or true).
func (h *handler[P]) planReset(w http.ResponseWriter, r *http.Request) {
	id := workflow.RunID(r.PathValue("id"))
	v := r.URL.Query()
	b := resetBody{From: v.Get("from"), NextKey: v["next_key"], KeepDone: truthy(v.Get("keep_done")),
		DropSignals: truthy(v.Get("drop_signals"))}
	req := b.request()
	if _, ok := h.runResource(w, r, id, ActionPlanReset, func(res *Resource) { res.Reset = &req }); !ok {
		return
	}
	p, err := h.a.PlanReset(r.Context(), id, req)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	l := h.links(r, id)
	l.plan(&p)
	writeJSON(w, http.StatusOK, l.redactLinks(p))
}

func truthy(s string) bool { return s == "1" || s == "true" }

func (h *handler[P]) resetRun(w http.ResponseWriter, r *http.Request) {
	id := workflow.RunID(r.PathValue("id"))
	var b resetBody
	if !readJSON(w, r, &b) {
		return
	}
	req := b.request()
	res, ok := h.runResource(w, r, id, ActionResetRun, func(res *Resource) { res.Reset = &req })
	if !ok {
		return
	}
	if b.Seen == "" {
		h.fail(w, r, h.notLookedAt(r.Context(), id, req))
		return
	}
	if err := h.a.ResetAt(r.Context(), id, req, RunAt{Attempt: b.Attempt, Generation: b.Generation}); err != nil {
		h.fail(w, r, err)
		return
	}
	h.done(w, r, res)
}

// notLookedAt refuses a reset that names no preview, since only a person who looked at one
// can say yes to what is done twice. A reset that has none is refused for its own reason.
func (h *handler[P]) notLookedAt(ctx context.Context, id workflow.RunID, req journal.ResetRequest) error {
	if _, err := h.a.PlanReset(ctx, id, req); err != nil && !errors.Is(err, workflow.ErrUnsupported) {
		return err
	}
	return fmt.Errorf("%w: look at the preview of this reset first (reset-plan), and send its mark as seen", workflow.ErrMisuse)
}

// done answers a run's change. The run as it is now is shown only when the
// caller may see it (visible); otherwise the answer is {ok}.
func (h *handler[P]) done(w http.ResponseWriter, r *http.Request, res Resource) {
	row, ok := h.visibleRun(r, res.Run)
	if !ok {
		h.answer(w, r, http.StatusOK, map[string]any{"ok": true})
		return
	}
	h.answer(w, r, http.StatusOK, map[string]any{"ok": true, "run": h.a.runOf(row)}, res.Run)
}

// runOp serves a run's change that takes no options.
func (h *handler[P]) runOp(action Action, op func(ctx context.Context, id workflow.RunID) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := workflow.RunID(r.PathValue("id"))
		res, ok := h.runResource(w, r, id, action)
		if !ok {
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
	res, ok := h.runResource(w, r, id, ActionMoveRun, func(res *Resource) { res.Version = b.Version })
	if !ok {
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
	res, ok := h.runResource(w, r, id, ActionSend, func(res *Resource) { res.Signal = b.Signal })
	if !ok {
		return
	}
	if err := h.a.Send(r.Context(), id, b.Signal, b.Value, b.DeliveryID); err != nil {
		h.fail(w, r, err)
		return
	}
	h.done(w, r, res)
}
