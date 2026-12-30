package e2e

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/cli"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
)

type order struct {
	ID string `json:"id"`
}

type receipt struct {
	OK bool `json:"ok"`
}

var approve = workflow.NewSignal[bool]("approve")

// orderV1 reserves, then waits for an approval.
var orderV1 = workflow.Define("order", func(ctx workflow.Ctx, in order) (receipt, error) {
	if _, err := workflow.Run(ctx, "reserve", func(context.Context) (string, error) { return "r-" + in.ID, nil }); err != nil {
		return receipt{}, err
	}
	ok, err := workflow.Wait(ctx, "approval", approve)
	return receipt{OK: ok}, err
}, workflow.Accepts(approve))

// orderEdited is the same version with its first call changed.
var orderEdited = workflow.Define("order", func(ctx workflow.Ctx, in order) (receipt, error) {
	if err := workflow.Sleep(ctx, "reserve", time.Second); err != nil {
		return receipt{}, err
	}
	ok, err := workflow.Wait(ctx, "approval", approve)
	return receipt{OK: ok}, err
}, workflow.Accepts(approve))

// server is a memory backend on a fake clock, one worker at a time, and
// the admin handler over HTTP.
type server struct {
	t     *testing.T
	ctx   context.Context
	clock *clock.Fake
	be    *memory.Backend
	eng   *engine.Engine
	w     *engine.Worker
	stop  func()
	srv   *httptest.Server
}

const token = "e2e-token"

func newServer(t *testing.T) *server {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	fake := clock.NewFake(time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC))
	s := &server{t: t, ctx: ctx, clock: fake, be: memory.New(memory.WithClock(fake))}
	s.serve(orderV1)
	auth := admin.Auth[string]{
		Identify: func(r *http.Request) (string, error) {
			if r.Header.Get("Authorization") != "Bearer "+token {
				return "", errors.New("no token")
			}
			return "ops", nil
		},
		Authorize: func(context.Context, admin.Request[string]) error { return nil },
		Name:      func(p string) string { return p },
	}
	// The handler reads the engine through a pointer the test swaps when it
	// deploys a new body.
	mux := http.NewServeMux()
	mux.Handle("/admin/", http.StripPrefix("/admin", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hd, err := admin.NewHandler(admin.New(s.eng), auth, admin.WithCursorKey([]byte("e2e cursor key, 32 bytes or more.")))
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		hd.ServeHTTP(w, r)
	})))
	s.srv = httptest.NewServer(mux)
	t.Cleanup(s.srv.Close)
	return s
}

// serve deploys defs on a new engine and worker; the one before drains.
func (s *server) serve(defs ...workflow.Definition) {
	s.t.Helper()
	if s.stop != nil {
		s.stop()
	}
	s.eng = engine.New(s.be, engine.Clock(s.clock), engine.Node("node-a"))
	s.w = s.eng.Worker()
	if err := s.w.Register(defs...); err != nil {
		s.t.Fatal(err)
	}
	if err := s.w.Schedule(workflow.Schedule(orderV1, "nightly", cron.Spec{Expr: "0 3 * * *"}, order{ID: "nightly"})); err != nil {
		s.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(s.ctx)
	done := make(chan error, 1)
	w := s.w
	go func() { done <- w.Start(ctx) }()
	s.stop = func() {
		if err := w.Drain(s.ctx); err != nil {
			s.t.Error(err)
		}
		cancel()
		<-done
	}
	s.t.Cleanup(func() {
		if s.stop != nil {
			s.stop()
			s.stop = nil
		}
	})
}

func (s *server) idle() {
	s.t.Helper()
	if err := s.w.Idle(s.ctx); err != nil {
		s.t.Fatal(err)
	}
}

// run runs the command against the server with the token.
func (s *server) run(args ...string) (int, string, string) {
	var out, errw bytes.Buffer
	env := map[string]string{cli.EnvURL: s.srv.URL + "/admin", cli.EnvToken: token}
	code := cli.Run(s.ctx, args, cli.Options{Stdout: &out, Stderr: &errw, Getenv: func(k string) string { return env[k] }})
	return code, out.String(), errw.String()
}

// must runs a command that must succeed and contain want.
func (s *server) must(want string, args ...string) string {
	s.t.Helper()
	code, out, errw := s.run(args...)
	if code != cli.ExitOK {
		s.t.Fatalf("%v: exit %d: %s", args, code, errw)
	}
	if !strings.Contains(out, want) {
		s.t.Fatalf("%v: output lacks %q:\n%s", args, want, out)
	}
	return out
}

// changed makes a run that stops as changed and returns its id.
func (s *server) changed() string {
	s.t.Helper()
	h, err := orderV1.Start(s.ctx, s.eng, order{ID: "o-1"})
	if err != nil {
		s.t.Fatal(err)
	}
	s.idle()
	id := string(h.Ref().ID)
	s.serve(orderEdited)
	s.must("send: "+id, "send", id, "approve", "true")
	s.idle()
	return id
}

// A changed run is found, explained and fixed from the command line.
func TestChangedRun(t *testing.T) {
	s := newServer(t)
	id := s.changed()
	s.must(id, "changed")
	out := s.must("status       changed", "inspect", id)
	for _, want := range []string{"reserve#0 was saved as a run, the code now makes a sleep", "what to do:", "Deploy the old body again"} {
		if !strings.Contains(out, want) {
			t.Fatalf("inspect lacks %q:\n%s", want, out)
		}
	}
	s.must("reserve#0", "reset", id, "--from", "~start", "--preview")
	s.must("order", "versions")
	// The fix the advice names first: the old body again, then resume.
	s.serve(orderV1)
	s.must("resume: "+id, "resume", id)
	s.idle()
	s.must("status       done", "inspect", id)
	if code, _, _ := s.run("resume", id); code != cli.ExitError {
		t.Fatalf("resuming a done run: exit %d", code)
	}
}

// The operations around a run work against the real handler.
func TestOperations(t *testing.T) {
	s := newServer(t)
	s.idle() // the worker has written its schedules
	s.must("nightly", "schedules")
	s.must("0 3 * * *", "schedule", "order", "nightly")
	out := s.must("started ", "trigger", "order", "nightly")
	run := strings.TrimSpace(strings.TrimPrefix(out, "started "))
	s.idle()
	s.must("waiting", "runs", "--flow", "order", "--status", "waiting")
	s.must("cancel: "+run+" is cancelled", "cancel", run)
	s.must("pause: queue mail", "pause", "--queue", "mail")
	s.must("mail", "pauses")
	s.must("unpause: queue mail", "unpause", "--queue", "mail")
	s.must("pause: order/nightly", "schedule", "order", "nightly", "pause")
	s.must("FLOW", "versions")
	s.must("order: new runs start on version", "version", "show", "order")
	s.must("ok: true", "health")
	s.must("dry run: 0 runs match", "resume", "--all", "--flow", "order", "--dry-run")
	// The worker is listed with what it serves, and gone after a clean stop.
	if out := s.must("node-a", "nodes"); !strings.Contains(out, "order[1]") {
		t.Fatalf("nodes does not say what node-a serves:\n%s", out)
	}
	s.stop()
	s.stop = nil
	if out := s.must("NODE", "nodes"); strings.Contains(out, "node-a") {
		t.Fatalf("a stopped worker is still listed:\n%s", out)
	}
}

// Without the token every command is refused with 401.
func TestAuth(t *testing.T) {
	s := newServer(t)
	var out, errw bytes.Buffer
	env := map[string]string{cli.EnvURL: s.srv.URL + "/admin"}
	code := cli.Run(s.ctx, []string{"runs"}, cli.Options{Stdout: &out, Stderr: &errw, Getenv: func(k string) string { return env[k] }})
	if code != cli.ExitError || !strings.Contains(errw.String(), "HTTP 401") {
		t.Fatalf("no token: %d %s", code, errw.String())
	}
}
