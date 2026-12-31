package engine_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// flaky fails its first try, then succeeds.
func flaky(name string, n *atomic.Int32) workflow.Flow[in, out] {
	return workflow.Define(name, func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "one", func(context.Context) (out, error) {
			if n.Add(1) == 1 {
				return out{}, errors.New("first try fails")
			}
			return out{N: int(n.Load())}, nil
		}, workflow.Retry(workflow.RetryPolicy{Attempts: 2}))
	})
}

// The engine's hooks watch every real try, the first Before outermost and its
// After last, and each After gets that try's error.
func TestHooksWatchEveryTry(t *testing.T) {
	var mu sync.Mutex
	var order []string
	var errs []error
	mark := func(s string) { mu.Lock(); order = append(order, s); mu.Unlock() }
	h := func(name string) workflow.Hooks {
		return workflow.Hooks{
			Before: func(ctx context.Context, c workflow.CallInfo) context.Context { mark(name + ">" + c.Key); return ctx },
			After: func(ctx context.Context, c workflow.CallInfo, r workflow.CallResult) {
				mark(name + "<" + c.Key)
				if name == "a" {
					mu.Lock()
					errs = append(errs, r.Err)
					mu.Unlock()
				}
			},
		}
	}
	r := newRig(t, engine.Hook(h("a"), h("b")))
	var n atomic.Int32
	fl := flaky("hooked", &n)
	r.worker(r.eng, defs(fl))
	hd, err := fl.Start(r.ctx, r.eng, in{ID: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := hd.Result(r.ctx); err != nil || got.N != 2 {
		t.Fatalf("result %+v, %v", got, err)
	}
	mu.Lock()
	defer mu.Unlock()
	want := "a>one#0 b>one#0 b<one#0 a<one#0 a>one#0 b>one#0 b<one#0 a<one#0"
	if got := strings.Join(order, " "); got != want {
		t.Fatalf("order\n got %s\nwant %s", got, want)
	}
	if len(errs) != 2 || errs[0] == nil || !strings.Contains(errs[0].Error(), "first try fails") || errs[1] != nil {
		t.Fatalf("After errors %v, want the first try's error, then nil", errs)
	}
}

// A hook that panics changes nothing: the try runs once, the run ends done,
// and the engine logs each panic once, at Error.
func TestHookPanicChangesNothing(t *testing.T) {
	bad := workflow.Hooks{
		Before: func(context.Context, workflow.CallInfo) context.Context { panic("before bug") },
		After:  func(context.Context, workflow.CallInfo, workflow.CallResult) { panic("after bug") },
	}
	r := newRig(t, engine.Hook(bad))
	var n atomic.Int32
	fl := plain("hookpanic", &n)
	r.worker(r.eng, defs(fl))
	hd, err := fl.Start(r.ctx, r.eng, in{ID: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := hd.Result(r.ctx); err != nil || got.N != 1 || n.Load() != 1 {
		t.Fatalf("result %+v, %v, %d tries", got, err, n.Load())
	}
	for _, s := range []string{"before bug", "after bug"} {
		if n := hookPanics(r.log.String(), s); n != 1 {
			t.Fatalf("%d Error lines for %q, want 1:\n%s", n, s, r.log.String())
		}
	}
}

// hookPanics counts the Error log lines that report a hook's panic with v.
func hookPanics(log, v string) int {
	n := 0
	for _, line := range strings.Split(log, "\n") {
		if strings.Contains(line, `"level":"ERROR"`) && strings.Contains(line, `"msg":"a hook panicked"`) && strings.Contains(line, `"panic":"`+v+`"`) {
			n++
		}
	}
	return n
}

// A run that a failed call ended tells its Observer the call's key and codes
// as fields, with the generation and attempt of the notice.
func TestObservedFailureFields(t *testing.T) {
	var mu sync.Mutex
	var failed []journal.Observed
	obs := func(o journal.Observed) {
		if o.Status == journal.RunFailed {
			mu.Lock()
			failed = append(failed, o)
			mu.Unlock()
			changed()
		}
	}
	r := newRig(t, engine.Observe(obs))
	fl := workflow.Define("fails", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "pay", func(context.Context) (out, error) {
			return out{}, workflow.Permanent(errors.New("declined"))
		})
	})
	r.worker(r.eng, defs(fl))
	hd, err := fl.Start(r.ctx, r.eng, in{ID: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := hd.Result(r.ctx); err == nil {
		t.Fatal("the run did not fail")
	}
	r.eventually("the failed notice", func() bool { mu.Lock(); defer mu.Unlock(); return len(failed) > 0 })
	mu.Lock()
	defer mu.Unlock()
	o := failed[0]
	if !o.FromCall() || o.Call != "pay#0" || !strings.Contains(o.Code, "permanent") || o.Generation != 1 || o.Attempt != 1 {
		t.Fatalf("notice call %q code %q generation %d attempt %d", o.Call, o.Code, o.Generation, o.Attempt)
	}
}

var errBlocked = errors.New("blocked by policy")

var icChild = workflow.Define("ic-child", func(ctx workflow.Ctx, in order) (receipt, error) { return receipt{Total: 1}, nil })

var icParent = workflow.Define("ic-parent", func(ctx workflow.Ctx, in order) (receipt, error) {
	return workflow.Call(ctx, "child", icChild, in)
})

// TestStartInterceptors: a refusal stops a Start, and a Call's child passes
// through the interceptors too.
func TestStartInterceptors(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	seen := map[string]int{}
	library := map[string]bool{}
	parents := map[string]workflow.RunID{}
	refuse := func(ctx context.Context, r workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
		seen[r.Flow]++
		library[r.Flow], parents[r.Flow] = workflow.StartOrigin(ctx).FromLibrary(), r.Parent.ID
		if r.Flow == "smoke-child" {
			return workflow.RunRef{}, errBlocked
		}
		return next(ctx, r)
	}
	eng := engine.New(memory.New(), engine.Poll(20*time.Millisecond), engine.InterceptStart(refuse))
	w := eng.Worker()
	if err := w.Register(icParent, icChild); err != nil {
		t.Fatal(err)
	}
	go func() { _ = w.Start(ctx) }()
	if _, err := child.Start(ctx, eng, order{ID: "x"}); !errors.Is(err, errBlocked) {
		t.Fatalf("start: %v, want the refusal", err)
	}
	h, err := icParent.Start(ctx, eng, order{ID: "o"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(ctx); err != nil {
		t.Fatal(err)
	}
	if err := w.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if seen["ic-parent"] != 1 || seen["ic-child"] != 1 {
		t.Fatalf("interceptors saw %v, want the parent's start and its child's once each", seen)
	}
	// A child's key is the library's: its start says so and names its
	// parent, so a source guard (lib/guard) lets it pass.
	if library["ic-parent"] || !library["ic-child"] || parents["ic-child"] != h.Ref().ID || parents["ic-parent"] != "" {
		t.Fatalf("library origin %v, parents %v: want only the child marked, under %s", library, parents, h.Ref().ID)
	}
}

// TestFeatures: memory says what it has; the engine passes it on.
func TestFeatures(t *testing.T) {
	f := engine.New(memory.New()).Features()
	for _, x := range []journal.Feature{journal.Schedules, journal.InstantWake, journal.RunHistory} {
		if !f.Has(x) {
			t.Errorf("features %v lack %s", f, x)
		}
	}
	if f.Has(journal.Durable) || f.Has(journal.MultiNode) {
		t.Errorf("memory claims %v", f)
	}
}
