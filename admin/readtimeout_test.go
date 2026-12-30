package admin_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
)

// stuck is the memory backend whose Get of one run answers only when its ctx
// ends.
type stuck struct {
	*memory.Backend
	id workflow.RunID
}

func (b stuck) Get(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	if ref.ID != b.id {
		return b.Backend.Get(ctx, ref)
	}
	<-ctx.Done()
	return backend.RunRow{}, ctx.Err()
}

// short is a read time that ends soon.
const short = 50 * time.Millisecond

// endsLate checks that the page is there while the store answers, and an error
// and nothing else when run id hangs there.
func endsLate(t *testing.T, wd *world, id workflow.RunID, path string) {
	t.Helper()
	auth := (&allowAll{}).auth()
	if rec := do(t, newHandler(t, admin.New(engineOver(wd, wd.be)), auth), "GET", path, ""); rec.Code != http.StatusOK {
		t.Fatalf("GET %s: %d %s", path, rec.Code, rec.Body)
	}
	rec := do(t, newHandler(t, admin.New(engineOver(wd, stuck{wd.be, id})), auth, admin.WithReadTimeout(short)), "GET", path, "")
	if rec.Code != http.StatusGatewayTimeout || errCode(t, rec) != admin.CodeTimeout {
		t.Errorf("GET %s: %d %s", path, rec.Code, rec.Body)
	}
	var body map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || len(body) != 1 {
		t.Errorf("GET %s: %v, the body is not the error alone: %s", path, err, rec.Body)
	}
}

var asksOrder = workflow.Define("asks-order", func(ctx workflow.Ctx, in order) (receipt, error) {
	return workflow.Call(ctx, "sub", orderV1, in)
})

// A run that the store does not give in time is not taken for one that the
// caller may not see, that did not change or that is not there: the page, its
// advice and the preview of a reset end with an error.
func TestNoPageSaysWhatAnUnreadRunIs(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(orderV1, asksOrder)
	parent, err := asksOrder.Start(wd.ctx, eng, order{ID: "1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	children, err := eng.Query(wd.ctx, backend.RunQuery{Flow: "order"})
	if err != nil || len(children.Runs) != 1 {
		t.Fatal(children, err)
	}
	child := children.Runs[0].ID
	eng = wd.serve(orderEdited, asksOrder)
	if err := admin.New(eng).Send(wd.ctx, child, approve.Name(), []byte("true"), ""); err != nil {
		t.Fatal(err)
	}
	wd.idle()
	page := "/runs/" + string(parent.Ref().ID)
	endsLate(t, wd, child, page)
	endsLate(t, wd, child, page+"/reset-plan?from=sub%230")
	endsLate(t, wd, parent.Ref().ID, page)
}

// The run that holds a full limit does not come in time.
func TestNoPageHidesAnUnreadHolder(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(parcel, bundle)
	var ids []workflow.RunID
	for _, id := range []string{"1", "2"} {
		run, err := parcel.Start(wd.ctx, eng, order{ID: id})
		if err != nil {
			t.Fatal(err)
		}
		wd.idle()
		ids = append(ids, run.Ref().ID)
	}
	endsLate(t, wd, ids[0], "/runs/"+string(ids[1]))
}

// An Authorize that asks a store of its own, and gets no answer, refuses
// nothing on a read: the runs are not gone and the permission is not taken away.
func TestALateAuthorizeIsNoRefusal(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(orderV1)
	for _, id := range []string{"1", "2", "3"} {
		if _, err := orderV1.Start(wd.ctx, eng, order{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	wd.idle()
	for from := 1; from <= 3; from++ { // from this question on
		asked, auth := 0, (&allowAll{}).auth()
		auth.Authorize = func(ctx context.Context, _ admin.Request[user]) error {
			if asked++; asked < from {
				return nil
			}
			<-ctx.Done()
			return ctx.Err()
		}
		h := newHandler(t, admin.New(eng), auth, admin.WithReadTimeout(short))
		if rec := do(t, h, "GET", "/runs", ""); rec.Code != http.StatusGatewayTimeout || errCode(t, rec) != admin.CodeTimeout {
			t.Errorf("late from question %d on: %d %s", from, rec.Code, rec.Body)
		}
	}
}

// An Authorize whose connection has the deadline of its ctx can fail a moment
// before the ctx itself says that it has ended.
func TestALateAuthorizeBeforeItsCtxEnds(t *testing.T) {
	wd := newWorld(t)
	auth := (&allowAll{}).auth()
	auth.Authorize = func(ctx context.Context, _ admin.Request[user]) error {
		for end, _ := ctx.Deadline(); time.Now().Before(end); {
		}
		return errors.New("i/o timeout")
	}
	h := newHandler(t, admin.New(wd.serve(parcel)), auth, admin.WithReadTimeout(time.Millisecond))
	for range 300 {
		if rec := do(t, h, "GET", "/runs", ""); rec.Code != http.StatusGatewayTimeout {
			t.Fatalf("answered %d %s", rec.Code, rec.Body)
		}
	}
}

// Reads have the time WithReadTimeout says, HEAD too and Identify with them;
// zero is the default. A write has no bound: cut off, nobody could say whether
// it happened.
func TestWhichRequestsAreBounded(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(parcel)
	run, err := parcel.Start(wd.ctx, eng, order{ID: "1"})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		method, path string
		set          time.Duration
		low, high    time.Duration // of the time left; none: no bound
	}{
		{"GET", "/runs", 0, time.Second, admin.DefaultReadTimeout},
		{"GET", "/runs", time.Hour, time.Hour / 2, time.Hour},
		{"HEAD", "/runs", time.Hour, time.Hour / 2, time.Hour},
		{"POST", "/runs/" + string(run.Ref().ID) + "/cancel", time.Hour, 0, 0},
	} {
		asked, auth := 0, (&allowAll{}).auth()
		check := func(who string, ctx context.Context) {
			asked++
			end, bounded := ctx.Deadline()
			if left := time.Until(end); bounded != (c.high > 0) || bounded && (left < c.low || left > c.high) {
				t.Errorf("%s %s with %v: %s has a bound %v, %v left", c.method, c.path, c.set, who, bounded, left)
			}
		}
		identify, authorize := auth.Identify, auth.Authorize
		auth.Identify = func(r *http.Request) (user, error) { check("Identify", r.Context()); return identify(r) }
		auth.Authorize = func(ctx context.Context, req admin.Request[user]) error {
			check("Authorize", ctx)
			return authorize(ctx, req)
		}
		do(t, newHandler(t, admin.New(eng), auth, admin.WithReadTimeout(c.set)), c.method, c.path, "{}")
		if asked < 2 {
			t.Errorf("%s %s asked %d times", c.method, c.path, asked)
		}
	}
}
