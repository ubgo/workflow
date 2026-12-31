package admin_test

import (
	"errors"
	"net/http"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
)

// Pause pauses and resume resumes, in Go and over HTTP, and neither makes a
// schedule that is not there.
func TestPauseAndResumeSchedule(t *testing.T) {
	wd := scheduledWorld(t)
	a := admin.New(wd.serve(orderV1))
	wd.idle()
	h := newHandler(t, a, (&allowAll{}).auth())
	post := func(path string) error {
		if rec := do(t, h, "POST", path, `{}`); rec.Code != http.StatusOK {
			return errors.New(rec.Body.String())
		}
		return nil
	}
	for _, step := range []struct {
		what   string
		do     func() error
		paused bool
	}{
		{"PauseSchedule", func() error { return a.PauseSchedule(wd.ctx, "order", "nightly") }, true},
		{"ResumeSchedule", func() error { return a.ResumeSchedule(wd.ctx, "order", "nightly") }, false},
		{"POST pause", func() error { return post("/schedules/order/nightly/pause") }, true},
		{"POST resume", func() error { return post("/schedules/order/nightly/resume") }, false},
	} {
		if err := step.do(); err != nil {
			t.Fatalf("%s: %v", step.what, err)
		}
		if s, err := a.Schedule(wd.ctx, "order", "nightly"); err != nil || s.Paused != step.paused {
			t.Errorf("after %s: paused %v, %v", step.what, s.Paused, err)
		}
	}
	if err := errors.Join(a.PauseSchedule(wd.ctx, "order", "none"), a.ResumeSchedule(wd.ctx, "order", "none")); !errors.Is(err, workflow.ErrNotFound) {
		t.Errorf("a schedule that is not there: %v", err)
	}
}
