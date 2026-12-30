package admin_test

import (
	"net/http"
	"slices"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine/backend"
)

// A write's body is one JSON value: anything after it is refused, space
// is not.
func TestBodyOneValue(t *testing.T) {
	_, a, _ := changedRun(t)
	h := newHandler(t, a, (&allowAll{}).auth())
	for body, want := range map[string]int{
		`{"queue":"mail"} junk`:             http.StatusBadRequest,
		`{"queue":"mail"}{"queue":"other"}`: http.StatusBadRequest,
		`{"queue":"mail"}` + " \n\t":        http.StatusOK,
	} {
		if rec := do(t, h, "POST", "/pause", body); rec.Code != want {
			t.Errorf("%q answered %d, want %d: %s", body, rec.Code, want, rec.Body)
		}
	}
}

// Routes that fix the statuses ignore a status in the URL rather than
// refuse it; /runs still refuses an unknown one.
func TestFixedStatusesIgnoreURL(t *testing.T) {
	_, a, _ := changedRun(t)
	allow := &allowAll{}
	h := newHandler(t, a, allow.auth())
	for _, p := range []string{"/changed?status=weird", "/failures?status=weird", "/changed?status=done"} {
		if rec := do(t, h, "GET", p, ""); rec.Code != http.StatusOK {
			t.Errorf("%s answered %d %s", p, rec.Code, rec.Body)
		}
	}
	var q *backend.RunQuery
	for _, s := range allow.seen {
		if s.Action == admin.ActionListChanged {
			q = s.Resource.Query
		}
	}
	if q == nil || !slices.Equal(q.Statuses, []workflow.RunStatus{workflow.StatusChanged}) {
		t.Errorf("authorized query %+v", q)
	}
	if rec := do(t, h, "GET", "/runs?status=weird", ""); rec.Code != http.StatusBadRequest {
		t.Errorf("/runs?status=weird answered %d", rec.Code)
	}
}

// Authorize sees the statuses a bulk action will act on, the defaults
// included, and the limit it applies.
func TestBulkAuthorizeSeesDefaults(t *testing.T) {
	_, a, _ := changedRun(t)
	allow := &allowAll{}
	h := newHandler(t, a, allow.auth())
	for path, want := range map[string][]workflow.RunStatus{
		"/runs/cancel": {workflow.StatusQueued, workflow.StatusRunning, workflow.StatusWaiting},
		"/runs/resume": {workflow.StatusFailed, workflow.StatusChanged},
	} {
		allow.seen = nil
		if rec := do(t, h, "POST", path, `{"flow":"order","dryRun":true}`); rec.Code != http.StatusOK {
			t.Fatalf("%s answered %d %s", path, rec.Code, rec.Body)
		}
		q := allow.seen[0].Resource.Query // then a show-run ask per run
		if q == nil || !slices.Equal(q.Statuses, want) || q.Limit != admin.DefaultLimit {
			t.Errorf("%s authorized %+v, want statuses %v", path, q, want)
		}
	}
}
