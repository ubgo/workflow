package cli

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

// A redirect (to a login page, say) is an error, never a success, and the
// caller's headers do not follow it.
func TestRedirectNotFollowed(t *testing.T) {
	var followed bool
	login := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		followed = true
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"runs":[]}`))
	}))
	t.Cleanup(login.Close)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, login.URL+"/sso", http.StatusFound)
	}))
	t.Cleanup(srv.Close)
	code, _, errw := runCLI(t, srv, map[string]string{EnvToken: "tok"}, "changed")
	if code != ExitError || !strings.Contains(errw, "redirect") {
		t.Fatalf("a redirect: exit %d %s", code, errw)
	}
	if followed {
		t.Fatal("the CLI followed the redirect")
	}
}

// Every answer must be JSON: a 200 HTML page is not a success.
func TestJSONRequired(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(srv.Close)
	for _, args := range [][]string{{"health"}, {"cancel", "r_1"}, {"pause", "--queue", "q"}} {
		code, _, errw := runCLI(t, srv, nil, args...)
		if code != ExitError || !strings.Contains(errw, "not JSON") {
			t.Errorf("%q: exit %d %s", args, code, errw)
		}
	}
}

// The user and password of --url never reach an error.
func TestURLRedacted(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	addr := srv.URL
	srv.Close() // nothing listens there now
	u, err := url.Parse(addr + "/admin")
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword("alice", "hunter2")
	ftp := *u
	ftp.Scheme = "ftp"
	tok := *u
	tok.User = nil
	tok.RawQuery = "token=qsecret"
	tok.Fragment = "fsecret"
	for _, base := range []string{u.String(), ftp.String(), tok.String()} {
		code, _, errw := runCLI(t, nil, map[string]string{EnvURL: base}, "health")
		if code == ExitOK || leaksURL(errw) {
			t.Errorf("%d %s", code, errw)
		}
		code, _, errw = runCLI(t, nil, nil, "--url", base, "health")
		if code == ExitOK || leaksURL(errw) {
			t.Errorf("--url: %d %s", code, errw)
		}
	}
}

// leaksURL reports whether s shows a secret of TestURLRedacted's URLs.
func leaksURL(s string) bool {
	for _, secret := range []string{"hunter2", "alice", "qsecret", "fsecret"} {
		if strings.Contains(s, secret) {
			return true
		}
	}
	return false
}

// version set made its change: a failed read after it warns and exits 0.
func TestVersionSetReadFails(t *testing.T) {
	_, srv := newFake(t, map[string]answer{
		"POST /flows/order/version": {body: `{"ok":true}`},
		"GET /flows/order/version":  {status: 500, body: `{"error":{"code":"internal","message":"internal error"}}`},
	})
	code, _, errw := runCLI(t, srv, nil, "version", "set", "order", "2")
	if code != ExitOK || !strings.Contains(errw, "done, but reading the flow back failed") {
		t.Fatalf("exit %d %s", code, errw)
	}
	if code, _, _ := runCLI(t, srv, nil, "version", "show", "order"); code != ExitError {
		t.Fatalf("show with a failed read: exit %d", code)
	}
}

// Help never prints the password of the URL from the environment.
func TestHelpRedactsURL(t *testing.T) {
	u := &url.URL{Scheme: "https", Host: "ops.example", Path: "/admin", User: url.UserPassword("alice", "hunter2"), RawQuery: "token=qsecret", Fragment: "fsecret"}
	for _, args := range [][]string{{"help", "runs"}, {"runs", "--help"}} {
		_, out, _ := runCLI(t, nil, map[string]string{EnvURL: u.String()}, args...)
		if leaksURL(out) || !strings.Contains(out, "ops.example") {
			t.Errorf("%q printed %s", args, out)
		}
	}
}
