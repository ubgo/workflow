package admin_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// halfReadRuns is a backend that cannot read the run bad, and so cannot cancel its
// child either.
type halfReadRuns struct {
	*memory.Backend
	bad, child workflow.RunID
}

func (b halfReadRuns) damaged() error {
	return &backend.DamagedRunsError{IDs: []workflow.RunID{b.bad}, Err: errors.New("hunter2 is no JSON")}
}

func (b halfReadRuns) Query(ctx context.Context, q backend.RunQuery) (backend.RunPage, error) {
	page, err := b.Backend.Query(ctx, q)
	n := len(page.Runs)
	page.Runs = slices.DeleteFunc(page.Runs, func(r backend.RunRow) bool { return r.ID == b.bad })
	if err != nil || n == len(page.Runs) {
		return page, err
	}
	return page, b.damaged()
}

func (b halfReadRuns) Cancel(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
	if id == b.child {
		return nil, fmt.Errorf("cancel %s: %w", id, b.damaged())
	}
	return b.Backend.Cancel(ctx, id)
}

// TestADamagedRunHidesNoOther: lists, queues and bulk actions go on past a run that
// cannot be read. The answer over HTTP counts it, and only the log names it.
func TestADamagedRunHidesNoOther(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(orderV1)
	var ids []workflow.RunID
	for i := range 5 {
		h, err := orderV1.Start(wd.ctx, eng, order{ID: fmt.Sprint("d-", i)})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, h.Ref().ID)
	}
	slices.Sort(ids)
	bad, child := ids[1], ids[3]
	good := []workflow.RunID{ids[0], ids[2], ids[3], ids[4]}
	a := admin.New(engineOver(wd, halfReadRuns{wd.be, bad, child}))
	named := func(what string, err error) {
		t.Helper()
		var damaged *backend.DamagedRunsError
		if !errors.As(err, &damaged) || !slices.Equal(damaged.IDs, []workflow.RunID{bad}) {
			t.Errorf("%s: %v, want the error that names the bad run", what, err)
		}
	}
	page, err := a.Runs(wd.ctx, backend.RunQuery{Flow: "order"})
	named("the list", err)
	if got := shownIDs(page.Runs); !slices.Equal(got, good) || page.Damaged != 1 {
		t.Errorf("the list has %v and %d damaged, want %v and 1", got, page.Damaged, good)
	}
	st, err := a.Queues(wd.ctx)
	named("the queues", err)
	if st.Scanned != 4 || st.Damaged != 1 || len(st.Queues) != 1 {
		t.Errorf("the queues: %+v, want 4 runs and 1 damaged", st)
	}

	var logs bytes.Buffer
	h := newHandler(t, a, (&allowAll{}).auth(), admin.WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
	ask := func(method, path, body string, into any) {
		t.Helper()
		logs.Reset()
		rec := do(t, h, method, path, body)
		if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), into) != nil {
			t.Fatalf("%s: %d %s", path, rec.Code, rec.Body)
		}
		if text := rec.Body.String(); strings.Contains(text, string(bad)) || strings.Contains(text, "hunter2") {
			t.Errorf("%s: the answer names the bad run or tells of its row: %s", path, text)
		}
		if !strings.Contains(logs.String(), string(bad)) {
			t.Errorf("%s: the log does not name the bad run: %s", path, logs.String())
		}
	}
	page = admin.Page{}
	ask("GET", "/runs?flow=order", "", &page)
	if got := shownIDs(page.Runs); !slices.Equal(got, good) || page.Damaged != 1 {
		t.Errorf("GET /runs has %v and %d damaged, want %v and 1", got, page.Damaged, good)
	}
	st = admin.QueueStats{}
	ask("GET", "/queues", "", &st)
	if st.Scanned != 4 || st.Damaged != 1 {
		t.Errorf("GET /queues: %+v, want 4 runs and 1 damaged", st)
	}
	var b admin.Bulk
	ask("POST", "/runs/cancel", `{"flow":"order"}`, &b)
	if b.Matched != 4 || b.Changed != 3 || b.Failed != 1 || b.Damaged != 1 {
		t.Errorf("a bulk cancel: %+v, want 3 cancelled, the child of the bad run refused, 1 damaged", b)
	}
}

func shownIDs(runs []admin.Run) (ids []workflow.RunID) {
	for _, r := range runs {
		ids = append(ids, r.ID)
	}
	return ids
}
