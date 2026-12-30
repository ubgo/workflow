package admin_test

import (
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"testing"
)

// jsAPIBase is app.js's apiBase, read from the script and run with Go's
// regexp (the pattern uses only syntax both share), so the test drives the
// page's own path logic.
func jsAPIBase(t *testing.T) func(string) string {
	t.Helper()
	src, err := os.ReadFile("ui/app.js")
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`function apiBase\(pathname\) \{ return pathname\.replace\(/(.+)/, '([^']*)'\); \}`).FindSubmatch(src)
	if m == nil {
		t.Fatal("app.js has no one-line apiBase")
	}
	re := regexp.MustCompile(string(m[1]))
	repl := string(m[2])
	return func(p string) string { return re.ReplaceAllLiteralString(p, repl) }
}

// The page reaches its API under a prefix and at the root: the base it
// computes plus an API path is the route itself, never a redirect or
// another host.
func TestUIReachesAPI(t *testing.T) {
	base := jsAPIBase(t)
	src, _ := os.ReadFile("ui/app.js")
	for _, m := range regexp.MustCompile(`api\('[A-Z]+', ([^,)]+)`).FindAllSubmatch(src, -1) {
		arg := string(m[1])
		if !strings.HasPrefix(arg, "'/") && !strings.HasPrefix(arg, "path(") && !strings.HasPrefix(arg, "method") {
			t.Errorf("an API path that does not start with a slash: %s", arg)
		}
	}
	_, a, _ := changedRun(t)
	h := newHandler(t, a, (&allowAll{}).auth())
	for _, mount := range []string{"/admin", "/ops/workflow", ""} {
		mux := http.NewServeMux()
		if mount == "" {
			mux.Handle("/", h)
		} else {
			mux.Handle(mount+"/", http.StripPrefix(mount, h))
		}
		srv := httptest.NewServer(mux)
		hc := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		for _, page := range []string{mount + "/ui/", mount + "/ui/index.html"} {
			res, err := hc.Get(srv.URL + page)
			if err != nil || res.StatusCode != http.StatusOK {
				t.Fatalf("page %s: %v %v", page, err, res)
			}
			_ = res.Body.Close()
			b := base(page)
			if b != mount {
				t.Errorf("page %s: base %q, want %q", page, b, mount)
			}
			if strings.HasPrefix(b+"/features", "//") {
				t.Errorf("page %s calls another host: %s", page, b+"/features")
			}
			res, err = hc.Get(srv.URL + b + "/features")
			if err != nil || res.StatusCode != http.StatusOK || !strings.HasPrefix(res.Header.Get("Content-Type"), "application/json") {
				t.Errorf("GET from page %s: %v %v", page, err, res)
			}
			if res != nil {
				_ = res.Body.Close()
			}
			res, err = hc.Post(srv.URL+b+"/pause", "application/json", strings.NewReader(`{"queue":"mail"}`))
			if err != nil || res.StatusCode != http.StatusOK {
				t.Errorf("POST from page %s: %v %v", page, err, res)
			}
			if res != nil {
				_ = res.Body.Close()
			}
		}
		srv.Close()
	}
}

// The mount prefix itself, with or without its slash, leads to the UI
// under the mount, not to the root of the site.
func TestBareMountReachesUI(t *testing.T) {
	_, a, _ := changedRun(t)
	h := newHandler(t, a, (&allowAll{}).auth())
	for _, mount := range []string{"/admin", "/ops/a:b"} {
		mux := http.NewServeMux()
		mux.Handle(mount, http.StripPrefix(mount, h))
		mux.Handle(mount+"/", http.StripPrefix(mount, h))
		srv := httptest.NewServer(mux)
		for _, start := range []string{mount, mount + "/"} {
			res, err := srv.Client().Get(srv.URL + start)
			if err != nil {
				t.Fatalf("%s: %v", start, err)
			}
			_ = res.Body.Close()
			if res.StatusCode != http.StatusOK || res.Request.URL.Path != mount+"/ui/" || !strings.HasPrefix(res.Header.Get("Content-Type"), "text/html") {
				t.Errorf("%s ended at %s with %d %s", start, res.Request.URL.Path, res.StatusCode, res.Header.Get("Content-Type"))
			}
		}
		srv.Close()
	}
}

// A list given to the browser's own replaceChildren, append or prepend shows as
// "[object ...]": the warnings of a reset's preview once did. Lists go through
// el and put, which take them.
func TestUIShowsListsThroughEl(t *testing.T) {
	src, err := os.ReadFile("ui/app.js")
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(string(src), ".replaceChildren("); n != 1 {
		t.Errorf("replaceChildren is called %d times: call put", n)
	}
	if !strings.Contains(string(src), "children.flat(Infinity)") {
		t.Error("el does not take a list in a list")
	}
}
