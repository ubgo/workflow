package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// seen is one request the fake server got.
type seen struct {
	method, path, query, ctype, auth, cookie string
	body                                     map[string]any
}

// fakeAPI answers "METHOD path" with a canned status and body and records
// every request.
type fakeAPI struct {
	mu      sync.Mutex
	answers map[string]answer
	got     []seen
}

type answer struct {
	status int
	body   string
}

func (f *fakeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	var m map[string]any
	_ = json.Unmarshal(b, &m)
	path := strings.TrimPrefix(r.URL.Path, "/admin")
	f.mu.Lock()
	f.got = append(f.got, seen{r.Method, path, r.URL.RawQuery, r.Header.Get("Content-Type"), r.Header.Get("Authorization"), r.Header.Get("Cookie"), m})
	a, ok := f.answers[r.Method+" "+path]
	f.mu.Unlock()
	if !ok {
		a = answer{404, `{"error":{"code":"not_found","message":"no such route"}}`}
	}
	if a.status == 0 {
		a.status = 200
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(a.status)
	_, _ = io.WriteString(w, a.body)
}

func (f *fakeAPI) last(t *testing.T) seen {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.got) == 0 {
		t.Fatal("no request reached the server")
	}
	return f.got[len(f.got)-1]
}

// runCLI runs the command against srv with env as the environment.
func runCLI(t *testing.T, srv *httptest.Server, env map[string]string, args ...string) (int, string, string) {
	t.Helper()
	var out, errw bytes.Buffer
	if env == nil {
		env = map[string]string{}
	}
	if _, ok := env[EnvURL]; !ok && srv != nil {
		env[EnvURL] = srv.URL + "/admin"
	}
	code := Run(context.Background(), args, Options{Stdout: &out, Stderr: &errw, Getenv: func(k string) string { return env[k] }})
	return code, out.String(), errw.String()
}

func newFake(t *testing.T, answers map[string]answer) (*fakeAPI, *httptest.Server) {
	f := &fakeAPI{answers: answers}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return f, srv
}
