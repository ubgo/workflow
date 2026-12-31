package admin

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
)

// bulkBody is a bulk action's filter.
type bulkBody struct {
	Flow     string               `json:"flow,omitempty"`
	Statuses []workflow.RunStatus `json:"statuses,omitempty"`
	Labels   map[string]string    `json:"labels,omitempty"`
	Limit    int                  `json:"limit,omitempty"`
	After    string               `json:"after,omitempty"` // the next of the answer before
	DryRun   bool                 `json:"dryRun,omitempty"`
}

// bulk serves a bulk action over the runs a filter matches.
//
// The query Authorize sees is the one the operation runs: a filter without
// statuses carries def (the statuses the operation picks then), and the
// limit is the one the operation applies. Its After is a run id, and the next
// it answers is a sealed cursor, both as in the lists.
func (h *handler[P]) bulk(action Action, def []workflow.RunStatus, op func(ctx context.Context, q backend.RunQuery, dryRun bool, keep func(backend.RunRow) bool) (Bulk, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var b bulkBody
		if !readJSON(w, r, &b) {
			return
		}
		after, badAfter := h.cfg.cursor.open(b.After)
		q := backend.RunQuery{Flow: b.Flow, Statuses: b.Statuses, Labels: b.Labels, After: after, Limit: limitOf(b.Limit)}
		if len(q.Statuses) == 0 {
			q.Statuses = slices.Clone(def)
		}
		if !h.authorize(w, r, action, Resource{Query: &q, DryRun: b.DryRun}) {
			return
		}
		if badAfter != nil {
			badRequest(w, badAfter.Error())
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
		res, err := op(r.Context(), q, b.DryRun, h.keep(r)) // only runs the caller may see, dry or not
		if err != nil {
			// The counts so far go with the error: runs before it changed.
			var done *Bulk
			if res.Changed+res.Failed > 0 {
				done = &res
			}
			h.failWith(w, r, err, done)
			return
		}
		if res.Next != "" {
			if res.Next, err = h.cfg.cursor.seal(res.Next); err != nil {
				h.fail(w, r, err)
				return
			}
		}
		h.answer(w, r, http.StatusOK, res, res.Next)
	}
}

// prune removes ended runs before a time, only when every one of them is a
// run the caller may see (Admin.pruneChecked); dryRun counts them.
func (h *handler[P]) prune(w http.ResponseWriter, r *http.Request) {
	var b struct {
		Before time.Time `json:"before"`
		Limit  int       `json:"limit"`
		DryRun bool      `json:"dryRun,omitempty"`
	}
	if !readJSON(w, r, &b) {
		return
	}
	if !h.authorize(w, r, ActionPruneRuns, Resource{Before: b.Before, Limit: b.Limit, DryRun: b.DryRun}) {
		return
	}
	res, err := h.a.pruneChecked(r.Context(), b.Before, b.Limit, b.DryRun, h.cfg.prune, h.keep(r))
	if errors.Is(err, errPruneHidden) {
		if c, _ := r.Context().Value(callKey[P]{}).(*call[P]); c != nil {
			c.err = err.Error()
		}
		writeError(w, http.StatusForbidden, CodeForbidden, err.Error())
		return
	}
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.answer(w, r, http.StatusOK, map[string]any{"pruned": res.Changed, "matched": res.Matched, "dryRun": res.DryRun})
}
