package admin_test

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/clock"
)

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
