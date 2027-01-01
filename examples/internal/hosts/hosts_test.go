package hosts_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// monday is when each host's clock begins.
var monday = time.Date(2026, 3, 2, 12, 0, 0, 0, time.UTC)

var (
	ok          = workflow.NewSignal[string]("ok")
	errDeclined = errors.New("card declined")
	codes       = workflow.NewErrorCodes().MustRegister("pay/declined", errDeclined)
)

type (
	flow = workflow.Flow[string, string]
	body = func(workflow.Ctx, string) (string, error)
)

// define is a flow that takes the signal ok, as every flow here does.
func define(name string, b body, opts ...workflow.DefineOption) flow {
	return workflow.Define(name, b, append(opts, workflow.Accepts(ok))...)
}

// host is one place a run lives. A run has the id or the key its caller gives.
type host interface {
	// drive lets a new process with only this body take the run as far as it goes
	// by itself: over retries and sleeps, to its end or to a wait for a signal.
	// The first drive starts the run, and one of a stopped run resumes it.
	drive(t *testing.T, fl flow, run string) end
	// send gives a run the signal ok.
	send(t *testing.T, fl flow, run, value string)
	// reset starts a failed run's next attempt from its first failed call.
	reset(t *testing.T, fl flow, run string)
	// view is everything the store shows of a run.
	view(t *testing.T, fl flow, run string) journal.View
	// watch shows fn what the next drives save; nil ends that.
	watch(fn workflow.Observer)
}

// watched is the watch of a host. It changes between two drives only.
type watched struct{ fn workflow.Observer }

func (w *watched) watch(fn workflow.Observer) { w.fn = fn }

func (w *watched) observe(o workflow.Observed) {
	if w.fn != nil {
		w.fn(o)
	}
}

// end is where a drive left the run.
type end struct {
	status workflow.RunStatus
	out    string
	err    error
}

// eachHost runs fn on every host.
func eachHost(t *testing.T, fn func(t *testing.T, h host)) {
	t.Run("inline", func(t *testing.T) {
		t.Parallel()
		st := journal.NewMemoryJournal()
		fn(t, &inline{clk: clock.NewFake(monday), open: func() journal.InlineStore { return st }})
	})
	t.Run("files", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		fn(t, &inline{clk: clock.NewFake(monday), open: func() journal.InlineStore { return filestore.Dir(dir) }})
	})
	eachEngine(t, func(t *testing.T, h *engines) { fn(t, h) })
}

// eachEngine runs fn on the hosts that are an engine.
func eachEngine(t *testing.T, fn func(t *testing.T, h *engines)) {
	t.Run("memory", func(t *testing.T) {
		t.Parallel()
		clk := clock.NewFake(monday)
		be := memory.New(memory.WithClock(clk))
		fn(t, &engines{clk: clk, open: func(*testing.T) backend.Backend { return be }})
	})
	for _, e := range enginetest.Engines() {
		t.Run(e.Name, func(t *testing.T) {
			e.Need(t)
			t.Parallel()
			clk, loc := clock.NewFake(monday), e.Loc(t)
			fn(t, &engines{clk: clk, open: func(t *testing.T) backend.Backend { return e.Open(t, loc, sqlstore.WithClock(clk)).Backend() }})
		})
	}
}

// inline runs flows with RunInline.
type inline struct {
	watched
	clk  *clock.Fake
	open func() journal.InlineStore
}

func id(fl flow, run string) workflow.RunID { return workflow.RunID(fl.Name() + "-" + run) }

func (h *inline) drive(t *testing.T, fl flow, run string) end {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	out, err := workflow.RunInline(ctx, fl, "", workflow.Store(h.open()), workflow.RunIDOf(id(fl, run)), workflow.Clock(h.clk),
		workflow.WithErrors(codes), workflow.Grace(50*time.Millisecond), workflow.Observe(h.observe))
	var re *workflow.RunError
	switch {
	case err == nil:
		return end{workflow.StatusDone, out, nil}
	case errors.As(err, &re):
		return end{re.Status, out, err}
	case errors.Is(err, journal.ErrPinned): // this body may not take the run
		return end{workflow.RunStatus(h.view(t, fl, run).Status), out, nil}
	}
	t.Fatal(err)
	return end{}
}

func (h *inline) send(t *testing.T, fl flow, run, value string) {
	t.Helper()
	if _, err := h.open().Deliver(t.Context(), id(fl, run), journal.Record{ID: ok.Name(), Output: fmt.Appendf(nil, "%q", value), At: h.clk.Now()}); err != nil {
		t.Fatal(err)
	}
}

func (h *inline) reset(t *testing.T, fl flow, run string) {
	t.Helper()
	ctx, st, v := t.Context(), h.open(), h.view(t, fl, run)
	b, err := st.Begin(ctx, journal.BeginRequest{Run: v.Run, Operator: true, Now: h.clk.Now()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Reset(ctx, v.Run, b.Lease, journal.ResetRequest{From: v.Anchor, Now: h.clk.Now()}); err != nil {
		t.Fatal(err)
	}
}

func (h *inline) view(t *testing.T, fl flow, run string) journal.View {
	t.Helper()
	v, err := h.open().View(t.Context(), id(fl, run))
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// engines runs flows on workers over one backend. Every drive is a new process:
// it opens the backend again, and its engine and its worker end with it.
type engines struct {
	watched
	clk  *clock.Fake
	open func(t *testing.T) backend.Backend
	last *engine.Engine // of the newest drive, for what is asked between two
}

func (h *engines) engine(t *testing.T) *engine.Engine {
	return engine.New(h.open(t), engine.Clock(h.clk), engine.Errors(codes), engine.Grace(50*time.Millisecond), engine.Observe(h.observe))
}

// work starts a worker with these bodies and returns what stops it.
func (h *engines) work(t *testing.T, eng *engine.Engine, defs []workflow.Definition, schedules ...workflow.ScheduleDef) (stop func()) {
	t.Helper()
	w := eng.Worker()
	if err := errors.Join(w.Register(defs...), w.Schedule(schedules...)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() { ended <- w.Start(ctx) }()
	return func() {
		cancel()
		if err := <-ended; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("the worker stopped: %v", err)
		}
	}
}

func (h *engines) drive(t *testing.T, fl flow, run string) end {
	t.Helper()
	eng, ctx := h.engine(t), t.Context()
	h.last = eng
	// asked before the worker runs: a run that fails in this drive is not one to resume
	info, err := eng.Info(ctx, fl.Key(run))
	defer h.work(t, eng, []workflow.Definition{fl})()
	switch {
	case errors.Is(err, workflow.ErrNotFound):
		var started workflow.Handle[string]
		started, err = fl.Start(ctx, eng, "", workflow.Key(run), workflow.KeepKey())
		info.Ref = started.Ref()
	case err == nil && (info.Status == workflow.StatusChanged || info.Status == workflow.StatusFailed):
		err = eng.Resume(ctx, fl.Key(run))
	}
	if err != nil {
		t.Fatal(err)
	}
	return h.settle(t, eng, fl, info.Ref)
}

// settle moves the clock over what a run waits for by itself, until it ends or
// nothing but a signal, or another body, moves it.
func (h *engines) settle(t *testing.T, eng *engine.Engine, fl flow, ref workflow.RunRef) end {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	for {
		if err := eng.Idle(ctx); err != nil {
			t.Fatal(err)
		}
		info, err := eng.Info(ctx, ref)
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case info.Status == workflow.StatusRunning:
			t.Fatalf("the worker is idle and run %s is running", ref.ID)
		case info.Status != workflow.StatusWaiting && info.Status != workflow.StatusQueued:
			out, err := fl.Attach(eng, ref).Result(ctx)
			return end{info.Status, out, err}
		case !info.NextAt.After(h.clk.Now()):
			return end{info.Status, "", nil}
		}
		h.clk.Set(info.NextAt)
	}
}

func (h *engines) send(t *testing.T, fl flow, run, value string) {
	t.Helper()
	if err := workflow.Send(t.Context(), h.last, fl.Key(run), ok, value); err != nil {
		t.Fatal(err)
	}
}

func (h *engines) reset(t *testing.T, fl flow, run string) {
	t.Helper()
	if err := h.last.Reset(t.Context(), fl.Key(run), journal.ResetRequest{From: h.view(t, fl, run).Anchor}); err != nil {
		t.Fatal(err)
	}
}

func (h *engines) view(t *testing.T, fl flow, run string) journal.View {
	t.Helper()
	v, err := history.Read(t.Context(), h.last.Backend(), fl.Key(run))
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// world is what stands outside the flows. It remembers what it was asked, and a
// request under a key it has served has no second effect.
type world struct {
	mu     sync.Mutex
	asked  map[string]int // "<action> <input>"
	made   map[string]int // those that had an effect
	served map[string]bool
	fails  map[string]error // while an action is here, it fails
}

func newWorld() *world {
	return &world{asked: map[string]int{}, made: map[string]int{}, served: map[string]bool{}, fails: map[string]error{}}
}

// set makes an action fail from now on, or work again with nil.
func (w *world) set(action string, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.fails[action] = err
}

func (w *world) ask(ctx context.Context, action, in string) (string, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	req := strings.TrimSpace(action + " " + in)
	w.asked[req]++
	if err := w.fails[action]; err != nil {
		return "", err
	}
	if key, _ := workflow.CallKey(ctx); !w.served[key] {
		w.served[key] = true
		w.made[req]++
	}
	return req, nil
}

// counts says, for each request, how often it was asked and had an effect.
func (w *world) counts(reqs ...string) string {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []string
	for _, r := range reqs {
		out = append(out, fmt.Sprintf("%s %d/%d", r, w.asked[r], w.made[r]))
	}
	return strings.Join(out, ", ")
}

// do is a saved call of an action of the world.
func (w *world) do(ctx workflow.Ctx, callID, action, in string, opts ...workflow.CallOption) error {
	_, err := workflow.Do(ctx, callID, act{w, action}, in, opts...)
	return err
}

type act struct {
	w    *world
	name string
}

func (a act) Name() string                                       { return a.name }
func (a act) Run(ctx context.Context, in string) (string, error) { return a.w.ask(ctx, a.name, in) }

// say puts values in one line, a space between each two.
func say(vs ...any) string { return strings.TrimSpace(fmt.Sprintln(vs...)) }

func equal(t *testing.T, what string, got, want any) {
	t.Helper()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("%s: %v, want %v", what, got, want)
	}
}

// ends fails the test unless the drive left the run in status, with an error
// that says every one of says.
func ends(t *testing.T, e end, status workflow.RunStatus, says ...string) {
	t.Helper()
	if e.status != status {
		t.Fatalf("the run is %s (%v), want %s", e.status, e.err, status)
	}
	for _, s := range says {
		if e.err == nil || !strings.Contains(e.err.Error(), s) {
			t.Fatalf("the run's error is %v, want it to say %q", e.err, s)
		}
	}
}
