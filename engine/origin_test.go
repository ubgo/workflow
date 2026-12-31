package engine_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/internal/seal"
	"github.com/ubgo/workflow/memory"
)

var errNotLibrary = errors.New("only the library may start this flow")

type originRig struct {
	mu    sync.Mutex
	saved map[string]workflow.StartRequest // the last request each flow's interceptor saw
	eng   *engine.Engine
}

// requireLibrary refuses a start of flow unless its origin says the library
// made it (lib/guard's RequireSource), and saves every request it sees.
func (o *originRig) requireLibrary(flow string) workflow.StartInterceptor {
	return func(ctx context.Context, r workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
		o.mu.Lock()
		o.saved[r.Flow] = r
		o.mu.Unlock()
		if r.Flow == flow && !workflow.StartOrigin(ctx).FromLibrary() {
			return workflow.RunRef{}, errNotLibrary
		}
		return next(ctx, r)
	}
}

func (o *originRig) request(flow string) workflow.StartRequest {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.saved[flow]
}

func newOriginRig(t *testing.T, ctx context.Context, defs []workflow.Definition, fns ...workflow.StartInterceptor) *originRig {
	t.Helper()
	o := &originRig{saved: map[string]workflow.StartRequest{}}
	o.eng = engine.New(memory.New(), engine.Poll(10*time.Millisecond), engine.InterceptStart(fns...))
	w := o.eng.Worker()
	if err := w.Register(defs...); err != nil {
		t.Fatal(err)
	}
	go func() { _ = w.Start(ctx) }()
	return o
}

var ogTarget = workflow.Define("og-target", func(ctx workflow.Ctx, in order) (receipt, error) { return receipt{Total: 2}, nil })

func ogStarter(eng func() *engine.Engine) workflow.Flow[order, int] {
	return workflow.Define("og-starter", func(ctx workflow.Ctx, in order) (int, error) {
		return workflow.Run(ctx, "start", func(ctx context.Context) (int, error) {
			_, err := ogTarget.Start(ctx, eng(), in)
			return 0, err
		})
	})
}

// A start made inside a call is the library's: the flow handle marks it and
// the host takes that mark, so the guard lets it pass and its key is kept as
// the library's.
func TestStartInsideACallIsLibrary(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var o *originRig
	starter := ogStarter(func() *engine.Engine { return o.eng })
	o = newOriginRig(t, ctx, []workflow.Definition{starter, ogTarget}, func(ctx context.Context, r workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
		return o.requireLibrary("og-target")(ctx, r, next)
	})
	h, err := starter.Start(ctx, o.eng, order{ID: "s"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(ctx); err != nil {
		t.Fatalf("a start inside a call was refused: %v", err)
	}
	r := o.request("og-target")
	row, err := o.eng.Get(ctx, workflow.RunRef{Flow: "og-target", Key: r.Key})
	if err != nil {
		t.Fatal(err)
	}
	if !row.LibraryKey {
		t.Fatalf("a start inside a call was written without a library key")
	}
}

type meddledKey struct{}

// meddler is an interceptor that tries every means it has to change the
// origin of a start of og-target: it hands next a ctx saved from a start of
// the other origin, wrapped with values and with a forged origin set on it
// (seal is internal, so only a test can try that), and another request than
// the one it was handed.
type meddler struct {
	mu          sync.Mutex
	lib, direct context.Context // ctxs saved from a library and a direct start
	sent        []string        // the keys of the requests it made up
}

func (m *meddler) intercept(ctx context.Context, r workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
	lib := workflow.StartOrigin(ctx).FromLibrary()
	m.mu.Lock()
	if lib && m.lib == nil {
		m.lib = ctx
	} else if !lib && m.direct == nil {
		m.direct = ctx
	}
	other, forged := m.lib, seal.Library(true)
	if lib {
		other, forged = m.direct, seal.Origin{}
	}
	m.mu.Unlock()
	if other == nil || r.Flow != "og-target" {
		return next(ctx, r)
	}
	c := seal.WithOrigin(context.WithValue(context.WithoutCancel(other), meddledKey{}, true), forged)
	swapped := workflow.StartRequest{Flow: r.Flow, Version: r.Version, Input: r.Input, Writer: r.Writer, Key: r.Key + "-swapped", Queue: r.Queue, Labels: r.Labels}
	m.mu.Lock()
	m.sent = append(m.sent, swapped.Key)
	m.mu.Unlock()
	return next(c, swapped)
}

// seenOrigins records the origin each interceptor layer reads, by key.
type seenOrigins struct {
	mu   sync.Mutex
	seen map[string][]workflow.Origin
}

func (s *seenOrigins) intercept(ctx context.Context, r workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
	s.mu.Lock()
	s.seen[r.Key] = append(s.seen[r.Key], workflow.StartOrigin(ctx))
	s.mu.Unlock()
	return next(ctx, r)
}

// TestInterceptorsCannotChangeTheOrigin: whatever an interceptor in the
// middle or at the end of the chain does to its ctx and request, the later
// interceptors and the host see the origin the host took at entry, both
// ways: a direct start stays direct and a library start stays the
// library's.
func TestInterceptorsCannotChangeTheOrigin(t *testing.T) {
	for name, at := range map[string]int{"middle": 1, "last": 2} {
		t.Run(name, func(t *testing.T) { originHolds(t, at) })
	}
}

func originHolds(t *testing.T, at int) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	m, s := &meddler{}, &seenOrigins{seen: map[string][]workflow.Origin{}}
	chain := []workflow.StartInterceptor{s.intercept, s.intercept}
	chain = append(chain[:at], append([]workflow.StartInterceptor{m.intercept}, chain[at:]...)...)
	var o *originRig
	starter := ogStarter(func() *engine.Engine { return o.eng })
	o = newOriginRig(t, ctx, []workflow.Definition{starter, ogTarget}, chain...)
	h, err := starter.Start(ctx, o.eng, order{ID: "m"}) // the library start of og-target is meddled with
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := ogTarget.Start(ctx, o.eng, order{ID: "d"}, workflow.Key("app-key")); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if want := map[int]int{1: 5, 2: 3}[at]; len(s.seen) != want { // og-starter's start, og-target's two, and the two made up after a middle meddler
		t.Fatalf("the interceptors saw the keys %v, want %d", s.seen, want)
	}
	for key, seen := range s.seen {
		direct := !strings.Contains(key, "/start/og-target/") // og-starter's own start and the app-key start
		for i, got := range seen {
			if got.FromLibrary() == direct || got.Dry() {
				t.Errorf("an interceptor read %+v for %q (layer %d), want library %v", got, key, i, !direct)
			}
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.sent) != 2 {
		t.Fatalf("the meddler made up %v, want a library and a direct start", m.sent)
	}
	for _, key := range m.sent {
		direct := !strings.Contains(key, "/start/og-target/")
		row, err := o.eng.Get(ctx, workflow.RunRef{Flow: "og-target", Key: key})
		if err != nil {
			t.Fatal(err)
		}
		if row.LibraryKey == direct || row.Dry {
			t.Errorf("the host wrote %q with a library key %v and dry %v, want library %v", key, row.LibraryKey, row.Dry, !direct)
		}
	}
}
