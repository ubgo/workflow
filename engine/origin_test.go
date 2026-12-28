package engine_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
)

var errNotLibrary = errors.New("only the library may start this flow")

type originRig struct {
	mu    sync.Mutex
	saved map[string]workflow.StartRequest // the last request each flow's interceptor saw
	eng   *engine.Engine
}

// requireLibrary refuses a start of flow unless its Origin says the library
// made it (lib/guard's RequireSource), and saves every request it sees.
func (o *originRig) requireLibrary(flow string) workflow.StartInterceptor {
	return func(ctx context.Context, r workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
		o.mu.Lock()
		o.saved[r.Flow] = r
		o.mu.Unlock()
		if r.Flow == flow && !r.Origin.FromLibrary() {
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

var ogChild = workflow.Define("og-child", func(ctx workflow.Ctx, in order) (receipt, error) { return receipt{Total: 1}, nil })

var ogParent = workflow.Define("og-parent", func(ctx workflow.Ctx, in order) (receipt, error) {
	return workflow.Call(ctx, "child", ogChild, in)
})

// A child's request, Origin and all, saved by an interceptor and passed to a
// direct Start, is a direct start: the Origin a request carries is a copy for
// reading, and only the host says where a start came from.
func TestSavedOriginOnDirectStartIsDirect(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var o *originRig
	o = newOriginRig(t, ctx, []workflow.Definition{ogParent, ogChild}, func(ctx context.Context, r workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
		return o.requireLibrary("og-child")(ctx, r, next)
	})
	h, err := ogParent.Start(ctx, o.eng, order{ID: "p"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(ctx); err != nil {
		t.Fatalf("the child was refused: %v", err)
	}
	saved := o.request("og-child")
	if !saved.Origin.FromLibrary() {
		t.Fatalf("the child's start was not marked as the library's: %+v", saved)
	}
	lib := saved.Origin
	saved.Key += "-again" // a fresh key, so only the origin decides
	if _, err := o.eng.Start(ctx, saved); !errors.Is(err, errNotLibrary) {
		t.Fatalf("a saved origin on a direct start: %v, want the guard's refusal", err)
	}
	if got := o.request("og-child"); got.Origin.FromLibrary() {
		t.Fatalf("the guard read a library origin on a direct start")
	}
	plain := engine.New(memory.New(), engine.Poll(10*time.Millisecond))
	saved.Parent = workflow.RunRef{}
	ref, err := plain.Start(ctx, saved)
	if err != nil {
		t.Fatal(err)
	}
	row, err := plain.Get(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if row.LibraryKey {
		t.Fatalf("a direct start with a copied origin was written with a library key")
	}
	// An interceptor that puts the saved origin on a direct start on its way
	// to next lends it nothing either.
	lend := func(ctx context.Context, r workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
		r.Origin = lib
		return next(ctx, r)
	}
	lent := engine.New(memory.New(), engine.Poll(10*time.Millisecond), engine.InterceptStart(lend))
	saved.Key += "-lent"
	if ref, err = lent.Start(ctx, saved); err != nil {
		t.Fatal(err)
	}
	if row, err = lent.Get(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if row.LibraryKey {
		t.Fatalf("an interceptor lent a library origin to a direct start")
	}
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

// An interceptor that changes a library start's key on its way to next
// starts another run than the library meant, so that run is a direct one.
func TestChangedKeyLosesTheOrigin(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var o *originRig
	starter := ogStarter(func() *engine.Engine { return o.eng })
	rekey := func(ctx context.Context, r workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
		if r.Flow == "og-target" {
			r.Key = "chosen-by-the-app"
		}
		return next(ctx, r)
	}
	o = newOriginRig(t, ctx, []workflow.Definition{starter, ogTarget}, rekey)
	h, err := starter.Start(ctx, o.eng, order{ID: "k"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(ctx); err != nil {
		t.Fatal(err)
	}
	row, err := o.eng.Get(ctx, workflow.RunRef{Flow: "og-target", Key: "chosen-by-the-app"})
	if err != nil {
		t.Fatal(err)
	}
	if row.LibraryKey {
		t.Fatalf("a key an interceptor chose was written as the library's")
	}
}
