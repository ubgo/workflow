package admin_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine/backend"
)

// A list's Authorize sees the limit the list applies, not the one asked.
func TestListAuthorizeSeesLimit(t *testing.T) {
	_, a, _ := changedRun(t)
	allow := &allowAll{}
	h := newHandler(t, a, allow.auth())
	for path, want := range map[string]int{"/runs?limit=100000": admin.MaxLimit, "/runs": admin.DefaultLimit, "/changed?limit=7": 7} {
		allow.seen = nil
		do(t, h, "GET", path, "")
		if q := allow.seen[0].Resource.Query; q == nil || q.Limit != want {
			t.Errorf("%s authorized %+v, want limit %d", path, q, want)
		}
	}
}

// A list's cursor is the last row shown: a page that ends in hidden rows
// still leads to the rows after them, and never names a hidden run.
func TestListCursorSkipsHidden(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(orderV1)
	for _, id := range []string{"k-1", "k-2", "k-3"} {
		if _, err := orderV1.Start(wd.ctx, eng, order{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	a := admin.New(eng)
	all, err := a.Runs(wd.ctx, backend.RunQuery{Flow: "order"})
	if err != nil || len(all.Runs) != 3 {
		t.Fatalf("%+v %v", all, err)
	}
	hidden := all.Runs[1].ID
	h := newHandler(t, a, admin.Auth[user]{
		Identify: func(*http.Request) (user, error) { return user{}, nil },
		Authorize: func(_ context.Context, req admin.Request[user]) error {
			if req.Resource.Run == hidden {
				return errors.New("not yours")
			}
			return nil
		},
	})
	for _, limit := range []string{"1", "2"} { // 1: a page of hidden rows only; 2: a page that ends in one
		var got []workflow.RunID
		after := ""
		for range 5 {
			var pg admin.Page
			rec := do(t, h, "GET", "/runs?flow=order&limit="+limit+"&after="+after, "")
			if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &pg) != nil || pg.Next == hidden {
				t.Fatalf("limit %s: %d %s", limit, rec.Code, rec.Body)
			}
			for _, r := range pg.Runs {
				got = append(got, r.ID)
			}
			if pg.Next == "" {
				break
			}
			after = string(pg.Next)
		}
		if want := []workflow.RunID{all.Runs[0].ID, all.Runs[2].ID}; !slices.Equal(got, want) {
			t.Fatalf("limit %s: paged %v, want %v", limit, got, want)
		}
	}
}

// A list stops after MaxScan rows read, short of its page, with a sealed
// cursor that goes on: it never claims the end while runs follow. The
// cursor opens only under the key that sealed it.
func TestListScanBound(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(orderV1)
	var ids []workflow.RunID
	for i := range admin.MaxScan + 5 {
		h, err := orderV1.Start(wd.ctx, eng, order{ID: fmt.Sprint("s-", i)})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, h.Ref().ID)
	}
	slices.Sort(ids) // the memory backend lists by id
	shown := ids[len(ids)-1]
	var asked int
	auth := admin.Auth[user]{
		Identify: func(*http.Request) (user, error) { return user{}, nil },
		Authorize: func(_ context.Context, req admin.Request[user]) error {
			asked++
			if req.Resource.Run != "" && req.Resource.Run != shown {
				return errors.New("not yours")
			}
			return nil
		},
	}
	key := []byte("another test key, 32 bytes or more")
	h := newHandler(t, admin.New(eng), auth, admin.WithCursorKey(key))
	var first admin.Page
	rec := do(t, h, "GET", "/runs?limit=10", "")
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &first) != nil || len(first.Runs) != 0 || first.Next == "" {
		t.Fatalf("first page %d %s", rec.Code, rec.Body)
	}
	if asked > admin.MaxScan+1 {
		t.Errorf("one page asked Authorize %d times", asked)
	}
	for _, id := range ids {
		if string(first.Next) == string(id) {
			t.Fatalf("the cursor names a hidden run")
		}
	}
	got := pageAll(t, h, "/runs", 10, func(string, string) {})
	if !slices.Equal(got, []workflow.RunID{shown}) {
		t.Fatalf("paged %v, want %s", got, shown)
	}
	next := url.QueryEscape(string(first.Next))
	same := newHandler(t, admin.New(eng), auth, admin.WithCursorKey(key))
	if rec := do(t, same, "GET", "/runs?limit=10&after="+next, ""); rec.Code != http.StatusOK {
		t.Errorf("another handler with the same key: %d %s", rec.Code, rec.Body)
	}
	other := newHandler(t, admin.New(eng), auth)
	if rec := do(t, other, "GET", "/runs?limit=10&after="+next, ""); rec.Code != http.StatusBadRequest {
		t.Errorf("another key: %d %s", rec.Code, rec.Body)
	}
	if rec := do(t, h, "GET", "/runs?after=c.nonsense", ""); rec.Code != http.StatusBadRequest {
		t.Errorf("a broken cursor: %d %s", rec.Code, rec.Body)
	}
}

// With an Authorize, NewHandler needs a cursor key of at least
// MinCursorKey bytes: no key, an empty key (an unset environment variable)
// and a short key are refused. Without an Authorize every route is refused
// anyway, so no key is needed. A cursor sealed under the empty key does
// not open on a handler with a real key.
func TestCursorKeyRequired(t *testing.T) {
	wd := newWorld(t)
	a := admin.New(wd.serve(orderV1))
	auth := admin.Auth[user]{
		Identify:  func(*http.Request) (user, error) { return user{}, nil },
		Authorize: func(context.Context, admin.Request[user]) error { return nil },
	}
	for name, opts := range map[string][]admin.HandlerOption{
		"no key":    nil,
		"empty key": {admin.WithCursorKey([]byte{})},
		"nil key":   {admin.WithCursorKey(nil)},
		"31 bytes":  {admin.WithCursorKey(make([]byte, admin.MinCursorKey-1))},
	} {
		if h, err := admin.NewHandler(a, auth, opts...); !errors.Is(err, workflow.ErrMisuse) || h != nil {
			t.Errorf("%s: %v, handler %v", name, err, h != nil)
		}
	}
	if _, err := admin.NewHandler(a, auth, admin.WithCursorKey(make([]byte, admin.MinCursorKey))); err != nil {
		t.Errorf("a key of MinCursorKey bytes: %v", err)
	}
	for name, closed := range map[string]admin.Auth[user]{
		"zero":          {},
		"identify only": {Identify: auth.Identify},
	} {
		h, err := admin.NewHandler(a, closed)
		if err != nil {
			t.Fatalf("%s without a key: %v", name, err)
		}
		if rec := do(t, h, "GET", "/runs", ""); rec.Code != http.StatusForbidden {
			t.Errorf("%s: %d, want 403", name, rec.Code)
		}
	}

	h := newHandler(t, a, auth)
	forged := sealWith(t, nil, "r_0123456789abcdef0123456789abcdef")
	if rec := do(t, h, "GET", "/runs?after="+url.QueryEscape(forged), ""); rec.Code != http.StatusBadRequest {
		t.Errorf("a cursor sealed under the empty key: %d %s", rec.Code, rec.Body)
	}
}
