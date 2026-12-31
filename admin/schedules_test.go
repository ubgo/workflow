package admin_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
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
	for what, do := range map[string]func(ctx context.Context, flow, name string) error{"PauseSchedule": a.PauseSchedule, "ResumeSchedule": a.ResumeSchedule} {
		if err := do(wd.ctx, "order", "none"); !errors.Is(err, workflow.ErrNotFound) {
			t.Errorf("%s of a schedule that is not there: %v", what, err)
		}
	}
}

// halfRead is a backend that cannot read one of its schedules.
type halfRead struct{ *memory.Backend }

func (b halfRead) ListSchedules(ctx context.Context) ([]backend.ScheduleRow, error) {
	rows, err := b.Backend.ListSchedules(ctx)
	if err != nil {
		return nil, err
	}
	rows = slices.DeleteFunc(rows, func(r backend.ScheduleRow) bool { return r.Def.Name == "broken" })
	return rows, &backend.DamagedSchedulesError{Names: []string{"order/broken"}, Err: errors.New("bad row")}
}

// A schedule that cannot be read hides no other: the list has the good ones and
// names the bad one, which can still be paused and deleted.
func TestADamagedScheduleHidesNoOther(t *testing.T) {
	ctx := t.Context()
	eng := engine.New(halfRead{memory.New()})
	for _, name := range []string{"nightly", "broken"} {
		if err := eng.PutSchedule(ctx, workflow.Schedule(orderV1, name, cron.Spec{Expr: "0 3 * * *"}, order{ID: name})); err != nil {
			t.Fatal(err)
		}
	}
	a := admin.New(eng)
	h := newHandler(t, a, (&allowAll{}).auth())
	rec := do(t, h, "GET", "/schedules", "")
	var got struct {
		Schedules []admin.Schedule `json:"schedules"`
		Damaged   []string         `json:"damaged"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || rec.Code != http.StatusOK {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	if len(got.Schedules) != 1 || got.Schedules[0].Name != "nightly" || !slices.Equal(got.Damaged, []string{"order/broken"}) {
		t.Errorf("the list: %+v", got)
	}
	if s, err := a.Schedule(ctx, "order", "nightly"); err != nil || s.Name != "nightly" {
		t.Errorf("the good one: %+v, %v", s, err)
	}
	var damaged *backend.DamagedSchedulesError
	if _, err := a.Schedule(ctx, "order", "broken"); !errors.As(err, &damaged) {
		t.Errorf("the bad one: %v, want the error that names it", err)
	}
	if _, err := a.TriggerSchedule(ctx, "order", "broken"); !errors.As(err, &damaged) {
		t.Errorf("a trigger of the bad one: %v, want the error that names it", err)
	}
	if err := a.PauseSchedule(ctx, "order", "broken"); err != nil {
		t.Errorf("pause: %v", err)
	}
	if err := a.DeleteSchedule(ctx, "order", "broken"); err != nil {
		t.Errorf("delete: %v", err)
	}
	if err := a.DeleteSchedule(ctx, "order", "broken"); !errors.Is(err, workflow.ErrNotFound) {
		t.Errorf("delete it again: %v, want ErrNotFound", err)
	}
}
