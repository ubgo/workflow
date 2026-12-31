package admin

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

// A request that did not come through ServeHTTP has no caller: it is refused
// without asking Authorize, which would otherwise decide about nobody.
func TestNoCallerIsRefused(t *testing.T) {
	asked := false
	h := &handler[string]{a: &Admin{}, auth: Auth[string]{
		Identify:  func(*http.Request) (string, error) { return "ops", nil },
		Authorize: func(context.Context, Request[string]) error { asked = true; return nil },
	}}
	r := httptest.NewRequest(http.MethodGet, "/features", nil)
	rec := httptest.NewRecorder()
	if h.authorize(rec, r, ActionFeatures, Resource{}) || rec.Code != http.StatusForbidden {
		t.Errorf("authorize answered %d", rec.Code)
	}
	if h.isAllowed(r, ActionShowRun, Resource{}) {
		t.Error("a second question was allowed")
	}
	if asked {
		t.Error("Authorize was asked")
	}
}
