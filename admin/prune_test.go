package admin_test

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
)

// sealWith seals id as a list cursor the way the handler does, under key.
func sealWith(t *testing.T, key []byte, id string) string {
	t.Helper()
	sum := sha256.Sum256(key)
	block, err := aes.NewCipher(sum[:])
	if err != nil {
		t.Fatal(err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}
	nonce := make([]byte, aead.NonceSize())
	out := aead.Seal(nonce, nonce, []byte(id), []byte("ubgo/workflow/admin list cursor v1"))
	return "c." + base64.RawURLEncoding.EncodeToString(out)
}

// A prune over HTTP needs a time at least PruneMargin in the past by the
// backend's clock (not the audit clock), so a run that ends after the
// visibility check is never pruned with the rest.
func TestPruneMargin(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(orderV1)
	a := admin.New(eng)
	h := newHandler(t, a, admin.Auth[user]{
		Identify:  func(*http.Request) (user, error) { return user{}, nil },
		Authorize: func(context.Context, admin.Request[user]) error { return nil },
	}, admin.WithClock(clock.NewFake(wd.clock.Now().Add(24*time.Hour)))) // the audit clock, a day ahead: the margin is on the backend's
	wd.clock.Advance(time.Hour)
	run, err := orderV1.Start(wd.ctx, eng, order{ID: "late"})
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.Cancel(wd.ctx, run.Ref()); err != nil {
		t.Fatal(err)
	}
	wd.idle() // the run ends now, after every prune time below
	for _, c := range []struct {
		ago  time.Duration
		want int
	}{{0, http.StatusBadRequest}, {admin.PruneMargin - time.Second, http.StatusBadRequest}, {admin.PruneMargin, http.StatusOK}} {
		for _, dry := range []bool{true, false} {
			body := fmt.Sprintf(`{"before":%q,"limit":10,"dryRun":%v}`, wd.clock.Now().Add(-c.ago).Format(time.RFC3339Nano), dry)
			rec := do(t, h, "POST", "/runs/prune", body)
			if rec.Code != c.want {
				t.Errorf("prune %s ago (dry %v): %d %s, want %d", c.ago, dry, rec.Code, rec.Body, c.want)
			}
			if c.want == http.StatusOK && !strings.Contains(rec.Body.String(), `"matched":0`) {
				t.Errorf("prune %s ago (dry %v) counted a run that ended later: %s", c.ago, dry, rec.Body)
			}
		}
	}
}

// endRuns starts n orders and cancels each, step apart on the fake clock,
// and returns their ids.
func endRuns(t *testing.T, wd *world, eng *engine.Engine, prefix string, n int, step time.Duration) []workflow.RunID {
	t.Helper()
	var ids []workflow.RunID
	for i := range n {
		h, err := orderV1.Start(wd.ctx, eng, order{ID: fmt.Sprint(prefix, i)})
		if err != nil {
			t.Fatal(err)
		}
		wd.idle()
		if err := eng.Cancel(wd.ctx, h.Ref()); err != nil {
			t.Fatal(err)
		}
		wd.idle()
		ids = append(ids, h.Ref().ID)
		wd.clock.Advance(step)
	}
	return ids
}

// pruneAt asks for a real or dry prune before at and returns the code, the
// runs pruned and the body.
func pruneAt(t *testing.T, h http.Handler, at time.Time, dry bool) (int, int, string) {
	t.Helper()
	rec := do(t, h, "POST", "/runs/prune", fmt.Sprintf(`{"before":%q,"limit":100,"dryRun":%v}`, at.Format(time.RFC3339Nano), dry))
	var res struct{ Pruned int }
	_ = json.Unmarshal(rec.Body.Bytes(), &res)
	return rec.Code, res.Pruned, rec.Body.String()
}

// openAuth lets every caller do everything.
var openAuth = admin.Auth[user]{
	Identify:  func(*http.Request) (user, error) { return user{}, nil },
	Authorize: func(context.Context, admin.Request[user]) error { return nil },
}

// The checked prune never stops for good: runs that ended after the time are
// not read (EndedBefore) and do not count toward the bound, however many;
// when more than the bound ended before it, an earlier time prunes them a
// share at a time.
func TestPruneBounds(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(orderV1)
	h := newHandler(t, admin.New(eng), openAuth, admin.WithPruneBound(3))
	early := endRuns(t, wd, eng, "a", 2, time.Minute)
	wd.clock.Advance(time.Hour)
	tB := wd.clock.Now()
	late := endRuns(t, wd, eng, "b", 6, time.Minute)
	wd.clock.Advance(time.Hour)
	left := func() int {
		n := 0
		for _, id := range append(append([]workflow.RunID{}, early...), late...) {
			if _, err := eng.Get(wd.ctx, workflow.RunRef{ID: id}); err == nil {
				n++
			}
		}
		return n
	}

	// 6 runs ended after tB, more than the bound of 3: they do not count.
	if code, pruned, body := pruneAt(t, h, tB, false); code != http.StatusOK || pruned != 2 || left() != 6 {
		t.Fatalf("prune before the late runs: %d %s, %d left", code, body, left())
	}
	// All 6 ended before now: more than 3 is refused, nothing pruned.
	if code, _, body := pruneAt(t, h, wd.clock.Now().Add(-admin.PruneMargin), false); code != http.StatusConflict || !strings.Contains(body, "pick an earlier time") || left() != 6 {
		t.Fatalf("prune over the check bound: %d %s, %d left", code, body, left())
	}
	// An earlier time takes 3, then the rest go.
	if code, pruned, body := pruneAt(t, h, tB.Add(3*time.Minute), false); code != http.StatusOK || pruned != 3 || left() != 3 {
		t.Fatalf("prune of a share: %d %s, %d left", code, body, left())
	}
	if code, pruned, body := pruneAt(t, h, wd.clock.Now().Add(-admin.PruneMargin), false); code != http.StatusOK || pruned != 3 || left() != 0 {
		t.Fatalf("prune of the rest: %d %s, %d left", code, body, left())
	}

	// 25 runs ended after tC, many times the bound: a prune before tC reads
	// none of them and finishes.
	tC := wd.clock.Now()
	endRuns(t, wd, eng, "c", 25, time.Second)
	wd.clock.Advance(time.Hour)
	for _, dry := range []bool{true, false} {
		if code, pruned, body := pruneAt(t, h, tC, dry); code != http.StatusOK || pruned != 0 || !strings.Contains(body, `"matched":0`) {
			t.Errorf("prune before 25 later runs (dry %v): %d %s", dry, code, body)
		}
	}
	if code, pruned, body := pruneAt(t, newHandler(t, admin.New(eng), openAuth), wd.clock.Now().Add(-admin.PruneMargin), false); code != http.StatusOK || pruned != 25 {
		t.Errorf("default bound: %d %s", code, body)
	}
}

// noEnd is a memory backend whose query breaks the EndedBefore contract for
// one run: its row comes back with no end time.
type noEnd struct {
	*memory.Backend
	id workflow.RunID
}

// Query implements backend.Querier with the run's end time blanked.
func (b noEnd) Query(ctx context.Context, q backend.RunQuery) (backend.RunPage, error) {
	p, err := b.Backend.Query(ctx, q)
	for i := range p.Runs {
		if p.Runs[i].ID == b.id {
			p.Runs[i].Ended = time.Time{}
		}
	}
	return p, err
}

// A backend whose query returns a row outside EndedBefore (here a run with
// no end time) makes the checked prune fail closed: nothing is pruned, and
// the answer is a bare internal error that names no run.
func TestPruneBackendContract(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(orderV1)
	ids := endRuns(t, wd, eng, "n", 1, 2*time.Hour)
	h := newHandler(t, admin.New(engine.New(noEnd{wd.be, ids[0]}, engine.Clock(wd.clock))), openAuth)
	for _, at := range []time.Time{wd.clock.Now().Add(-time.Hour), wd.clock.Now().Add(-admin.PruneMargin)} {
		for _, dry := range []bool{true, false} {
			if code, _, body := pruneAt(t, h, at, dry); code != http.StatusInternalServerError || strings.Contains(body, string(ids[0])) {
				t.Errorf("prune at %s (dry %v): %d %s", at, dry, code, body)
			}
		}
	}
	if _, err := eng.Get(wd.ctx, workflow.RunRef{ID: ids[0]}); err != nil {
		t.Errorf("the run with no end time was pruned: %v", err)
	}
}
